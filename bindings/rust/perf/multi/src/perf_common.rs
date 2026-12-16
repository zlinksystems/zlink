//! Multi perf common utilities.

#[path = "perf_measurement.rs"]
mod measurement;
#[path = "perf_send_phase.rs"]
mod send_phase;

pub use measurement::*;
pub use send_phase::*;

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::path::Path;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};
use zlink::{
    AutoHwmProfile, Context, DealerSocket, Message, Monitorable, POLLCOMPLETION, POLLIN,
    PairSocket, PollEvent, Poller, PubSocket, Received, RecvFlags, RecvResult, RouterSocket,
    SocketMonitor, SocketMonitorEventMask, SocketMonitorOpenOptions, StreamSocket, SubSocket,
    SubmitError, SubmitResult, ZlinkError,
};

const DEFAULT_TIMEOUT_MS: usize = 200;

/// Socket timeout option from a Core-style millisecond value: negative waits
/// indefinitely (`None`), zero or more is that many milliseconds.
pub fn timeout_ms(ms: i32) -> Option<std::time::Duration> {
    u64::try_from(ms).ok().map(std::time::Duration::from_millis)
}

pub const STOP_TOKEN: &[u8] = b"__zlink_perf_stop__";
pub const STOP_TIMEOUT: Duration = Duration::from_secs(2);

pub const PUBSUB_TOPIC: &str = "bench";

pub const HEADER_SIZE: usize = 29;
pub const PHASE_WARMUP: u8 = 0;
pub const PHASE_ACTIVE: u8 = 1;
pub const PHASE_COOLDOWN: u8 = 2;
pub const PHASE_LATENCY: u8 = 3;
pub const MAGIC: u32 = 0x5A4C_4E4B; // "ZLNK"
pub const BENCHMARK_RUN_ID: u32 = 1;
const DEFAULT_MULTI_MONITOR_HWM_BYTES: u64 = 4_096_000;
const DEFAULT_MULTI_CONNECT_READY_TIMEOUT_MS: usize = 10_000;

#[derive(Clone, Copy)]
struct ReadyTask {
    slot: usize,
    generation: u64,
}

struct ConcurrentReadyState {
    queue: Mutex<VecDeque<ReadyTask>>,
    owner: Thread,
}

struct ConcurrentTaskWake {
    ready: Arc<ConcurrentReadyState>,
    slot: usize,
    generation: u64,
    queued: AtomicBool,
}

impl ConcurrentTaskWake {
    fn schedule(&self) {
        if self.queued.swap(true, Ordering::AcqRel) {
            return;
        }
        self.ready
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push_back(ReadyTask {
                slot: self.slot,
                generation: self.generation,
            });
        self.ready.owner.unpark();
    }
}

impl Wake for ConcurrentTaskWake {
    fn wake(self: Arc<Self>) {
        self.schedule();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.schedule();
    }
}

struct ConcurrentTask<F: Future> {
    future: Pin<Box<F>>,
    wake: Arc<ConcurrentTaskWake>,
}

struct ConcurrentTaskSlot<F: Future> {
    task: Option<ConcurrentTask<F>>,
    generation: u64,
    free_position: Option<usize>,
}

pub struct ConcurrentTasks<F: Future> {
    slots: Vec<ConcurrentTaskSlot<F>>,
    free_slots: Vec<usize>,
    ready: Arc<ConcurrentReadyState>,
    local_ready: VecDeque<ReadyTask>,
    pending: usize,
    // Futures are polled and slot ownership is mutated only by the creating
    // application thread. Wakers may enqueue ready indexes from Core threads.
    _single_thread: PhantomData<Rc<()>>,
}

impl<F: Future> ConcurrentTasks<F> {
    pub fn new(slots: usize) -> Self {
        let mut task_slots: Vec<_> = (0..slots)
            .map(|_| ConcurrentTaskSlot {
                task: None,
                generation: 0,
                free_position: None,
            })
            .collect();
        let mut free_slots = Vec::with_capacity(slots);
        for slot in (0..slots).rev() {
            task_slots[slot].free_position = Some(free_slots.len());
            free_slots.push(slot);
        }
        Self {
            slots: task_slots,
            free_slots,
            ready: Arc::new(ConcurrentReadyState {
                queue: Mutex::new(VecDeque::new()),
                owner: thread::current(),
            }),
            local_ready: VecDeque::new(),
            pending: 0,
            _single_thread: PhantomData,
        }
    }

    pub fn insert(&mut self, slot: usize, future: F) {
        assert!(slot < self.slots.len(), "task slot is out of range");
        assert!(
            self.slots[slot].task.is_none(),
            "task slot is already occupied"
        );
        self.remove_free_slot(slot);
        self.install(slot, future);
    }

    pub fn push(&mut self, future: F) -> usize {
        let slot = if let Some(slot) = self.free_slots.pop() {
            self.slots[slot].free_position = None;
            slot
        } else {
            self.slots.push(ConcurrentTaskSlot {
                task: None,
                generation: 0,
                free_position: None,
            });
            self.slots.len() - 1
        };
        self.install(slot, future);
        slot
    }

    pub fn poll_ready(&mut self) -> Vec<(usize, F::Output)> {
        let mut completed = Vec::new();
        self.poll_ready_with(|slot, output| completed.push((slot, output)));
        completed
    }

    pub fn poll_ready_with(&mut self, mut complete: impl FnMut(usize, F::Output)) -> usize {
        self.poll_ready_while(|slot, output| {
            complete(slot, output);
            true
        })
    }

    // A paced admission may consume the last due send in this turn.
    pub fn poll_ready_while(
        &mut self,
        mut complete: impl FnMut(usize, F::Output) -> bool,
    ) -> usize {
        // Poll only the indexes that were newly inserted or explicitly woken
        // before this turn. A self-wake during poll remains queued for the next
        // turn, preventing one always-ready Future from monopolizing the loop.
        let mut scheduled = std::mem::take(&mut self.local_ready);
        {
            let mut ready_queue = self
                .ready
                .queue
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            scheduled.append(&mut ready_queue);
        }
        let mut completed = 0;
        while let Some(ready_task) = scheduled.pop_front() {
            if ready_task.slot >= self.slots.len()
                || self.slots[ready_task.slot].generation != ready_task.generation
            {
                continue;
            }
            let Some(task) = self.slots[ready_task.slot].task.as_mut() else {
                continue;
            };

            task.wake.queued.store(false, Ordering::Release);
            let waker = Waker::from(Arc::clone(&task.wake));
            let mut context = TaskContext::from_waker(&waker);
            if let Poll::Ready(output) = task.future.as_mut().poll(&mut context) {
                self.slots[ready_task.slot].task = None;
                self.release_slot(ready_task.slot);
                completed += 1;
                if !complete(ready_task.slot, output) {
                    break;
                }
            }
        }
        self.local_ready = scheduled;
        completed
    }

    pub fn is_pending(&self, slot: usize) -> bool {
        self.slots[slot].task.is_some()
    }

    pub fn pending_count(&self) -> usize {
        self.pending
    }

    pub fn any_pending(&self) -> bool {
        self.pending != 0
    }

    fn install(&mut self, slot: usize, future: F) {
        let generation = self.slots[slot].generation.wrapping_add(1);
        self.slots[slot].generation = generation;
        let wake = Arc::new(ConcurrentTaskWake {
            ready: Arc::clone(&self.ready),
            slot,
            generation,
            queued: AtomicBool::new(true),
        });
        self.slots[slot].task = Some(ConcurrentTask {
            future: Box::pin(future),
            wake: Arc::clone(&wake),
        });
        self.pending += 1;
        self.local_ready.push_back(ReadyTask { slot, generation });
    }

    fn remove_free_slot(&mut self, slot: usize) {
        let position = self.slots[slot]
            .free_position
            .take()
            .expect("free task slot is missing from the free list");
        let removed = self.free_slots.swap_remove(position);
        debug_assert_eq!(removed, slot);
        if position < self.free_slots.len() {
            let moved = self.free_slots[position];
            self.slots[moved].free_position = Some(position);
        }
    }

    fn release_slot(&mut self, slot: usize) {
        debug_assert!(self.slots[slot].task.is_none());
        debug_assert!(self.slots[slot].free_position.is_none());
        self.slots[slot].free_position = Some(self.free_slots.len());
        self.free_slots.push(slot);
        self.pending -= 1;
    }
}

pub fn encode_header(buf: &mut [u8], phase: u8, msg_size: u32, seq: u64) {
    encode_header_at(buf, phase, msg_size, seq, now_ns());
}

pub fn encode_header_at(buf: &mut [u8], phase: u8, msg_size: u32, seq: u64, sent: u64) {
    buf[0..4].copy_from_slice(&MAGIC.to_le_bytes());
    buf[4..8].copy_from_slice(&BENCHMARK_RUN_ID.to_le_bytes());
    buf[8] = phase;
    buf[9..13].copy_from_slice(&msg_size.to_le_bytes());
    buf[13..21].copy_from_slice(&seq.to_le_bytes());
    buf[21..29].copy_from_slice(&sent.to_le_bytes());
}

pub fn decode_magic(data: &[u8]) -> u32 {
    if data.len() < HEADER_SIZE {
        return 0;
    }
    u32::from_le_bytes(data[0..4].try_into().unwrap())
}

pub fn decode_phase(data: &[u8]) -> u8 {
    if data.len() < HEADER_SIZE {
        return u8::MAX;
    }
    data[8]
}

pub fn decode_msg_size(data: &[u8]) -> u32 {
    if data.len() < HEADER_SIZE {
        return 0;
    }
    u32::from_le_bytes(data[9..13].try_into().unwrap())
}

pub fn decode_run_id(data: &[u8]) -> u32 {
    if data.len() < HEADER_SIZE {
        return 0;
    }
    u32::from_le_bytes(data[4..8].try_into().unwrap())
}

pub fn decode_sent_ts_ns(data: &[u8]) -> i64 {
    if data.len() < HEADER_SIZE {
        return 0;
    }
    i64::from_le_bytes(data[21..29].try_into().unwrap())
}

pub fn message_payload<'a>(parts: &'a [Message]) -> &'a [u8] {
    let expected = measurement_part_count();
    if parts.len() != expected || (expected == 2 && !parts[1].as_bytes().is_empty()) {
        return &[];
    }
    parts.first().map(|part| part.as_bytes()).unwrap_or(&[])
}

pub fn measurement_part_count() -> usize {
    // Read once because this helper is on every measured-message path.
    static PART_COUNT: OnceLock<usize> = OnceLock::new();
    *PART_COUNT.get_or_init(|| {
        if std::env::var("PERF_PART_COUNT").ok().as_deref() == Some("1") {
            1
        } else {
            2
        }
    })
}

#[macro_export]
macro_rules! perf_submit_measurement_async {
    ($operation:expr, $payload:expr) => {{
        let operation = $operation.message($payload);
        if $crate::common::measurement_part_count() == 2 {
            operation
                .message(zlink::Message::try_from(&[] as &[u8]).expect("empty measurement tail"))
                .submit()
        } else {
            operation.submit()
        }
    }};
}

type RoutedReplyFuture = Pin<Box<dyn Future<Output = Result<(), SubmitError>> + Send>>;
pub(crate) type RoutedReplySubmit =
    dyn FnMut(&Received) -> Result<Option<RoutedReplyFuture>, SubmitError>;

struct RoutedReplyAdmission {
    admitted: RoutedReplyFuture,
    received: Option<Received>,
}

impl Future for RoutedReplyAdmission {
    type Output = (Received, Result<(), SubmitError>);

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        self.admitted
            .as_mut()
            .poll(cx)
            .map(|result| (self.received.take().expect("active routed reply"), result))
    }
}

/// Submits every received reply immediately and tracks backpressured
/// admissions independently through the shared completion poller.
pub struct RoutedReplySender {
    active: ConcurrentTasks<RoutedReplyAdmission>,
    reservation_full: Option<Received>,
    submit: Box<RoutedReplySubmit>,
}

impl RoutedReplySender {
    pub fn new() -> Self {
        Self::with_submit(Box::new(Self::submit))
    }

    pub(crate) fn with_submit(submit: Box<RoutedReplySubmit>) -> Self {
        Self {
            active: ConcurrentTasks::new(0),
            reservation_full: None,
            submit,
        }
    }

    pub fn enqueue(&mut self, received: Received) {
        match (self.submit)(&received) {
            Ok(Some(admitted)) => {
                // The binding consumes its packet on terminal failure. Keep the
                // original until admission in case its retry runs out of tokens.
                self.active.push(RoutedReplyAdmission {
                    admitted,
                    received: Some(received),
                });
            }
            Ok(None) => {}
            Err(error) => Self::handle_error(&mut self.reservation_full, received, error),
        }
    }

    pub fn advance(&mut self) {
        let retained = &mut self.reservation_full;
        self.active.poll_ready_with(|_, (received, result)| {
            if let Err(error) = result {
                Self::handle_error(retained, received, error);
            }
        });
    }

    pub fn process_poll(&mut self, revents: i16, mut receive: impl FnMut() -> Option<Received>) {
        // Poller::wait has already drained completions. Retry woken admissions
        // before receiving new replies that could take the released reservations.
        let retained = if revents & POLLCOMPLETION != 0 {
            self.reservation_full.take()
        } else {
            None
        };
        self.advance();
        if let Some(received) = retained {
            self.enqueue(received);
        }
        if revents & POLLIN != 0 {
            while self.can_receive() {
                let Some(received) = receive() else { break };
                self.enqueue(received);
            }
        }
    }

    pub fn can_receive(&self) -> bool {
        self.reservation_full.is_none()
    }

    pub(crate) fn poll_interest(&self) -> i16 {
        POLLCOMPLETION | if self.can_receive() { POLLIN } else { 0 }
    }

    fn submit(received: &Received) -> Result<Option<RoutedReplyFuture>, SubmitError> {
        let send = received.send();
        let mut parts = received
            .parts()
            .iter()
            .map(|part| part.try_clone().expect("clone routed reply payload"));
        let first = parts.next().expect("routed reply payload");
        let mut operation = send.message(first);
        for part in parts {
            operation = operation.message(part);
        }
        let submission = operation.submit()?;
        Ok((submission.result != SubmitResult::Ok).then_some(submission.admitted))
    }

    fn handle_error(retained: &mut Option<Received>, received: Received, error: SubmitError) {
        match error.code() {
            SubmitResult::Backpressured => {
                if retained.replace(received).is_some() {
                    panic!("routed reply failed: second tokenless Backpressured submission");
                }
            }
            SubmitResult::NotConnected | SubmitResult::NotFound => {}
            _ => panic!("routed reply failed: {error}"),
        }
    }

    pub fn any_pending(&self) -> bool {
        self.active.any_pending() || self.reservation_full.is_some()
    }
}

pub fn run_routed_relay(router: &RouterSocket, ctx: &Context, args: &MultiArgs, stop: &AtomicBool) {
    let poller = Poller::new().expect("poller");
    let mut replies = RoutedReplySender::new();
    let mut registered = replies.poll_interest();
    poller
        .add_socket(router, registered, 0)
        .expect("poller add");
    let mut events = [PollEvent::default()];
    let mut wait = |timeout| match poller.wait(&mut events, timeout) {
        Ok(0) => 0,
        Ok(_) => events[0].revents,
        Err(error) => panic!("poller wait failed: {error}"),
    };
    let mut received = Received::empty();
    let mut auto_hwm_printed = false;
    let mut revents = 0;
    while !stop.load(Ordering::Acquire) {
        let interest = replies.poll_interest();
        if interest != registered {
            poller
                .modify_socket(router, interest)
                .expect("poller modify");
            registered = interest;
        }
        // Bound idle waits so the stdin thread can stop an idle relay.
        revents = wait(100);
        if stop.load(Ordering::Acquire) {
            break;
        }
        replies.process_poll(revents, || {
            loop {
                match router.recv(&mut received, RecvFlags::DONT_WAIT) {
                    Ok(true) => {
                        if !auto_hwm_printed {
                            ctx.recalculate_auto_hwm().expect("recalculate auto hwm");
                            print_multi_auto_hwm_detail(
                                router,
                                "endpoint",
                                &args.transport,
                                args.msg_size,
                                "router",
                            );
                            auto_hwm_printed = true;
                        }
                        assert!(
                            received.routing_id().is_some()
                                && received.reply_token().is_none()
                                && !received.parts().is_empty(),
                            "invalid relay envelope"
                        );
                        return Some(std::mem::take(&mut received));
                    }
                    Ok(false) => return None,
                    Err(error) if error.code() == RecvResult::NoData => return None,
                    Err(error) => panic!("router recv failed: {error}"),
                }
            }
        });
        revents = 0;
    }

    // During STOP, service pending admissions up to the send deadline.
    if replies.any_pending() && registered != POLLCOMPLETION {
        poller
            .modify_socket(router, POLLCOMPLETION)
            .expect("poller modify for drain");
    }
    let deadline = Instant::now() + resolve_multi_send_drain_timeout();
    while replies.any_pending() {
        replies.process_poll(revents & POLLCOMPLETION, || None);
        if !replies.any_pending() || Instant::now() >= deadline {
            break;
        }
        let wait_ms = deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .clamp(1, 50) as i64;
        revents = wait(wait_ms);
    }
    assert!(!replies.any_pending(), "relay admission drain timed out");
}

pub fn now_ns() -> u64 {
    let mut value = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // CLOCK_MONOTONIC is one host-wide axis shared by the benchmark processes.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut value) };
    assert_eq!(result, 0, "clock_gettime(CLOCK_MONOTONIC) failed");
    (value.tv_sec as u64) * 1_000_000_000 + value.tv_nsec as u64
}

pub struct TlsPaths {
    pub cert: String,
    pub key: String,
    pub ca: String,
}

pub trait RawTlsSocket {
    fn set_tls_cert(&self, cert: &str) -> Result<(), ZlinkError>;
    fn set_tls_key(&self, key: &str) -> Result<(), ZlinkError>;
    fn set_tls_ca(&self, ca: &str) -> Result<(), ZlinkError>;
    fn set_tls_hostname(&self, hostname: &str) -> Result<(), ZlinkError>;
    fn set_tls_trust_system(&self, trust_system: bool) -> Result<(), ZlinkError>;
}

macro_rules! impl_raw_tls_socket {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl RawTlsSocket for $ty {
                fn set_tls_cert(&self, cert: &str) -> Result<(), ZlinkError> {
                    Ok(<$ty>::set_tls_cert(self, cert)?)
                }
                fn set_tls_key(&self, key: &str) -> Result<(), ZlinkError> {
                    Ok(<$ty>::set_tls_key(self, key)?)
                }
                fn set_tls_ca(&self, ca: &str) -> Result<(), ZlinkError> {
                    Ok(<$ty>::set_tls_ca(self, ca)?)
                }
                fn set_tls_hostname(&self, hostname: &str) -> Result<(), ZlinkError> {
                    Ok(<$ty>::set_tls_hostname(self, hostname)?)
                }
                fn set_tls_trust_system(&self, trust_system: bool) -> Result<(), ZlinkError> {
                    Ok(<$ty>::set_tls_trust_system(self, trust_system)?)
                }
            }
        )+
    };
}

impl_raw_tls_socket!(
    PairSocket,
    PubSocket,
    DealerSocket,
    RouterSocket,
    StreamSocket,
    SubSocket
);

fn resolve_perf_tls_paths_from(start: &Path) -> Option<TlsPaths> {
    let mut cur = if start.is_file() {
        start.parent()?.to_path_buf()
    } else {
        start.to_path_buf()
    };

    loop {
        for candidate in [
            cur.join("bindings")
                .join("cpp")
                .join("tests")
                .join("certs")
                .join("gen"),
            cur.join("bindings")
                .join("rust")
                .join("tests")
                .join("certs")
                .join("gen"),
            cur.join("bindings")
                .join("java")
                .join("tests")
                .join("certs"),
            cur.join("bindings")
                .join("dotnet")
                .join("tests")
                .join("certs"),
            cur.join("tests").join("certs").join("gen"),
        ] {
            if candidate.join("server.crt").is_file()
                && candidate.join("server.key").is_file()
                && candidate.join("ca.crt").is_file()
            {
                return Some(TlsPaths {
                    cert: candidate.join("server.crt").to_string_lossy().into_owned(),
                    key: candidate.join("server.key").to_string_lossy().into_owned(),
                    ca: candidate.join("ca.crt").to_string_lossy().into_owned(),
                });
            }
        }

        let parent = match cur.parent() {
            Some(parent) => parent.to_path_buf(),
            None => break,
        };
        if parent == cur {
            break;
        }
        cur = parent;
    }

    None
}

pub fn resolve_perf_tls_paths() -> Option<TlsPaths> {
    if let Ok(cwd) = std::env::current_dir() {
        if let Some(paths) = resolve_perf_tls_paths_from(&cwd) {
            return Some(paths);
        }
    }

    if let Ok(exe) = std::env::current_exe() {
        if let Some(paths) = resolve_perf_tls_paths_from(&exe) {
            return Some(paths);
        }
    }

    // Runners may start the binary outside the checkout with CARGO_TARGET_DIR
    // outside it too; the crate's source folder is always inside the checkout.
    resolve_perf_tls_paths_from(Path::new(env!("CARGO_MANIFEST_DIR")))
}

pub fn setup_raw_tls_server<S: RawTlsSocket>(socket: &S, tls: &TlsPaths) -> Result<(), ZlinkError> {
    socket.set_tls_cert(&tls.cert)?;
    socket.set_tls_key(&tls.key)?;
    Ok(())
}

pub fn setup_raw_tls_client<S: RawTlsSocket>(socket: &S, tls: &TlsPaths) -> Result<(), ZlinkError> {
    socket.set_tls_ca(&tls.ca)?;
    socket.set_tls_hostname("localhost")?;
    socket.set_tls_trust_system(false)?;
    Ok(())
}

pub fn emit_unsupported(pattern: &str, transport: &str, reason: &str) {
    let _ = reason;
    println!("UNSUPPORTED,rust,{pattern},{transport}");
    use std::io::Write;
    std::io::stdout().flush().ok();
}

pub fn is_transport_unsupported_error(err: &ZlinkError) -> bool {
    matches!(
        err.internal_errno(),
        libc::EPERM | libc::EACCES | libc::ENOTSUP
    )
}

pub fn handle_transport_setup_error<E>(pattern: &str, transport: &str, stage: &str, err: E) -> bool
where
    E: Into<ZlinkError> + Copy,
{
    let err = err.into();
    if is_transport_unsupported_error(&err) {
        emit_unsupported(
            pattern,
            transport,
            &format!("{stage}_errno_{}", err.internal_errno()),
        );
        return true;
    }
    false
}

pub fn is_stop_token(data: &[u8]) -> bool {
    data == STOP_TOKEN
}

pub fn is_stop_message(parts: &[Message]) -> bool {
    matches!(parts, [part] if is_stop_token(part.as_bytes()))
}

pub fn is_valid_message(data: &[u8], expected_size: usize) -> bool {
    data.len() >= HEADER_SIZE
        && decode_magic(data) == MAGIC
        && decode_run_id(data) == BENCHMARK_RUN_ID
        && decode_msg_size(data) as usize == expected_size
}

pub enum ReceivePath {
    // The one-way receiver checks the window before recv. Its peer tags
    // latency samples using the sender's own epoch.
    OneWay { before: u64 },
    Echo,
    Request,
}

// None rejects a record. A valid echo also settles its outstanding send
// during drain, independently of whether it contributes a paced diagnostic.
pub fn record_measurement_receive(
    data: &[u8],
    size: usize,
    now: u64,
    end: u64,
    sample_start: Option<u64>,
    path: ReceivePath,
    stats: &mut LatencyStats,
) -> Option<bool> {
    if !is_valid_message(data, size) {
        return None;
    }
    let phase = decode_phase(data);
    let received = match path {
        ReceivePath::OneWay { before } => before,
        _ => now,
    };
    let Some(start) = sample_start else {
        if phase != PHASE_ACTIVE {
            return None;
        }
        if matches!(path, ReceivePath::Request) {
            let sent = decode_sent_ts_ns(data);
            if sent <= 0 || sent as u64 > now {
                return None;
            }
        }
        if active_receive(received, end) {
            stats.record_received();
        }
        return Some(false);
    };

    let in_window = now >= start && received < end;
    if phase != PHASE_LATENCY {
        return (phase == PHASE_WARMUP && matches!(path, ReceivePath::OneWay { .. }))
            .then_some(in_window);
    }
    let sent = decode_sent_ts_ns(data);
    if sent > 0 && sent as u64 <= now {
        let elapsed = (now - sent as u64) as f64;
        match path {
            ReceivePath::OneWay { .. } => stats.record_ns(elapsed),
            _ if (start..end).contains(&(sent as u64)) => stats.record_ns(elapsed * 0.5),
            _ => {}
        }
    }
    Some(in_window)
}

// -- Latency stats -----------------------------------------------------------

pub struct LatencyStats {
    samples: Vec<f64>,
    received_count: u64,
    latency_count: u64,
    latency_sum_ns: f64,
    sample_cap: usize,
    samples_seen: u64,
    rng: u32,
}

impl LatencyStats {
    pub fn new() -> Self {
        Self::with_sample_cap(resolve_latency_sample_cap())
    }

    fn with_sample_cap(sample_cap: usize) -> Self {
        Self {
            samples: Vec::with_capacity(sample_cap),
            received_count: 0,
            latency_count: 0,
            latency_sum_ns: 0.0,
            sample_cap,
            samples_seen: 0,
            rng: 0xA341_316C,
        }
    }

    pub fn record_ns(&mut self, ns: f64) {
        self.record_received();
        self.record_latency_sample_ns(ns);
    }

    pub fn record_received(&mut self) {
        self.received_count += 1;
    }

    pub fn record_latency_sample_ns(&mut self, ns: f64) {
        let sample = if ns >= 0.0 { ns } else { 0.0 };
        self.latency_count += 1;
        self.latency_sum_ns += sample;
        self.samples_seen += 1;
        if self.sample_cap == 0 {
            return;
        }
        if self.samples.len() < self.sample_cap {
            self.samples.push(sample);
            return;
        }

        self.rng = self.rng.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let slot = (self.rng as u64) % self.samples_seen;
        if slot < self.sample_cap as u64 {
            self.samples[slot as usize] = sample;
        }
    }

    pub fn finish(&mut self) -> StatsResult {
        self.samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let mean = if self.latency_count > 0 {
            self.latency_sum_ns / self.latency_count as f64
        } else {
            0.0
        };
        let p95 = if self.samples.is_empty() {
            mean
        } else {
            percentile(&self.samples, 0.95)
        };
        let p99 = if self.samples.is_empty() {
            mean
        } else {
            percentile(&self.samples, 0.99)
        };
        StatsResult {
            count: self.received_count,
            latency_count: self.latency_count,
            p50_ns: percentile(&self.samples, 0.5),
            mean_ns: mean,
            p95_ns: p95,
            p99_ns: p99,
        }
    }
}

fn resolve_latency_sample_cap() -> usize {
    std::env::var("PERF_MULTI_LATENCY_SAMPLE_CAP")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(65_536)
}

// C perf_multi_metrics.hpp percentile_from_sorted(): linear interpolation
// between adjacent sorted samples (exact percentile, not nearest-rank).
fn percentile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if q <= 0.0 {
        return sorted[0];
    }
    if q >= 1.0 {
        return sorted[sorted.len() - 1];
    }
    let pos = (sorted.len() - 1) as f64 * q;
    let lo = pos as usize;
    let hi = if lo + 1 < sorted.len() { lo + 1 } else { lo };
    let frac = pos - lo as f64;
    sorted[lo] + (sorted[hi] - sorted[lo]) * frac
}

#[derive(Default)]
pub struct StatsResult {
    pub count: u64,
    pub latency_count: u64,
    pub p50_ns: f64,
    pub mean_ns: f64,
    pub p95_ns: f64,
    pub p99_ns: f64,
}

impl StatsResult {
    pub fn is_valid(&self) -> bool {
        self.count > 0 && self.latency_count > 0
    }
}

#[derive(Default)]
pub struct PhaseResult {
    pub throughput: f64,
    pub bandwidth: f64,
    pub latency_mean_ns: f64,
    pub latency_p95_ns: f64,
    pub latency_p99_ns: f64,
}

fn bandwidth_multiplier(pattern: &str) -> f64 {
    match pattern {
        "DEALER_ROUTER"
        | "DEALER_ROUTER_SENDSEND"
        | "DEALER_ROUTER_REQREP"
        | "ROUTER_ROUTER"
        | "ROUTER_ROUTER_SENDSEND"
        | "ROUTER_ROUTER_REQREP"
        | "STREAM" => 2.0,
        _ => 1.0,
    }
}

pub fn build_phase_result(
    pattern: &str,
    size: usize,
    duration_s: u64,
    stats: &StatsResult,
) -> PhaseResult {
    let throughput = if duration_s == 0 {
        0.0
    } else {
        stats.count as f64 / duration_s as f64
    };
    let bandwidth = throughput * size as f64 * bandwidth_multiplier(pattern) / 1_000_000.0;

    PhaseResult {
        throughput,
        bandwidth,
        latency_mean_ns: stats.mean_ns,
        latency_p95_ns: stats.p95_ns,
        latency_p99_ns: stats.p99_ns,
    }
}

// -- RESULT output -----------------------------------------------------------

pub fn print_phase_result(key: &str, phase: &PhaseResult) {
    println!("{key},throughput,{:.3}", phase.throughput);
    println!("{key},bandwidth,{:.3}", phase.bandwidth);
    println!("{key},latency,{:.6}", phase.latency_mean_ns / 1_000_000.0);
    println!(
        "{key},latency_p95,{:.6}",
        phase.latency_p95_ns / 1_000_000.0
    );
    println!(
        "{key},latency_p99,{:.6}",
        phase.latency_p99_ns / 1_000_000.0
    );
    use std::io::Write;
    std::io::stdout().flush().ok();
}

pub fn print_result(
    pattern: &str,
    transport: &str,
    size: usize,
    duration_s: u64,
    stats: &StatsResult,
) {
    if !stats.is_valid() {
        eprintln!("FAIL,current,{pattern},{transport},{size}");
        std::process::exit(1);
    }
    let key = format!("RESULT,current,{pattern},{transport},{size}");
    let phase = build_phase_result(pattern, size, duration_s, stats);
    print_phase_result(&key, &phase);
}

pub fn print_ready(endpoint: &str) {
    println!("READY,{endpoint}");
    use std::io::Write;
    std::io::stdout().flush().ok();
}

pub fn print_server_start_ready(msg_size: usize) {
    println!("SERVER_START_READY,{msg_size}");
    use std::io::Write;
    std::io::stdout().flush().ok();
}

pub fn open_connection_ready_monitor(socket: &dyn Monitorable) -> SocketMonitor {
    SocketMonitor::open_with_options(
        socket,
        SocketMonitorOpenOptions {
            events: SocketMonitorEventMask::CONNECTION_READY,
            monitor_hwm_bytes: resolve_multi_monitor_hwm_bytes(),
        },
    )
    .expect("connection-ready monitor")
}

pub fn print_multi_auto_hwm_detail(
    socket: &dyn Monitorable,
    label: &str,
    transport: &str,
    msg_size: usize,
    socket_type: &str,
) {
    let enabled = std::env::var("PERF_MULTI_PRINT_AUTO_HWM_DETAIL")
        .ok()
        .or_else(|| std::env::var("PERF_PRINT_AUTO_HWM_DETAIL").ok());
    if enabled.as_deref() == Some("0") {
        return;
    }
    let monitor = match SocketMonitor::open_with_options(
        socket,
        SocketMonitorOpenOptions {
            events: SocketMonitorEventMask::CONNECTION_READY,
            monitor_hwm_bytes: resolve_multi_monitor_hwm_bytes(),
        },
    ) {
        Ok(monitor) => monitor,
        Err(_) => return,
    };
    print_multi_auto_hwm_detail_from_monitor(&monitor, label, transport, msg_size, socket_type);
}

pub fn print_multi_auto_hwm_detail_from_monitor(
    monitor: &SocketMonitor,
    label: &str,
    transport: &str,
    msg_size: usize,
    socket_type: &str,
) {
    let snapshot = match monitor.status() {
        Ok(snapshot) => snapshot,
        Err(_) => return,
    };
    let role = match snapshot.auto_hwm_role {
        1 => "control",
        2 => "routed",
        3 => "fanout",
        4 => "recv_ingress",
        6 => "peer_queue",
        7 => "stream",
        _ => "none",
    };
    let profile = match snapshot.auto_hwm_profile {
        0 => "compact",
        1 => "low_latency",
        2 => "balanced",
        3 => "throughput",
        _ => "unknown",
    };
    let policy_class = match snapshot.auto_hwm_policy_class {
        1 => "fanout",
        3 => "recv_ingress",
        4 => "routed",
        5 => "peer_queue",
        6 => "stream",
        7 => "control",
        _ => "none",
    };
    let recalc_reason = match snapshot.auto_hwm_last_recalc_reason {
        zlink::AutoHwmRecalcReason::Initial => "initial",
        zlink::AutoHwmRecalcReason::RoleChange => "role_change",
        zlink::AutoHwmRecalcReason::PolicyToggle => "policy_toggle",
        zlink::AutoHwmRecalcReason::Refresh => "refresh",
        zlink::AutoHwmRecalcReason::DeferredShrink => "deferred_shrink",
        zlink::AutoHwmRecalcReason::None => "none",
    };
    let send_visible =
        !matches!(socket_type, "sub" | "xsub") || !matches!(role, "recv_ingress" | "control");
    let recv_visible = !matches!(socket_type, "pub" | "xpub") || role != "control";
    let pattern = std::env::var("PERF_MULTI_PATTERN")
        .ok()
        .or_else(|| std::env::var("PERF_PATTERN").ok())
        .unwrap_or_else(|| "unknown".to_string());
    let component = std::env::var("PERF_MULTI_COMPONENT").unwrap_or_else(|_| "process".to_string());
    println!(
        "AUTO_HWM_DETAIL,pattern={pattern},transport={transport},component={component},label={label},socket_type={socket_type},msg_size={msg_size},source=monitor_snapshot,enabled={},role={role},role_id={},profile={profile},profile_id={},policy_class={policy_class},policy_class_id={},sndhwm={},rcvhwm={},snd_pending_bytes={},rcv_pending_bytes={},effective_sndbuf={},effective_rcvbuf={},last_recalc_ms={},last_recalc_reason={recalc_reason},send_blocked_ratio_ppm={},deferred_sndhwm={},deferred_rcvhwm={},deferred_sndhwm_valid={},deferred_rcvhwm_valid={}",
        u8::from(snapshot.auto_hwm_enabled),
        snapshot.auto_hwm_role,
        snapshot.auto_hwm_profile,
        snapshot.auto_hwm_policy_class,
        if send_visible {
            snapshot.auto_hwm_applied_sndhwm_bytes.to_string()
        } else {
            "-".to_string()
        },
        if recv_visible {
            snapshot.auto_hwm_applied_rcvhwm_bytes.to_string()
        } else {
            "-".to_string()
        },
        snapshot.snd_pending_bytes,
        snapshot.rcv_pending_bytes,
        if send_visible {
            snapshot.auto_hwm_effective_sndbuf
        } else {
            0
        },
        if recv_visible {
            snapshot.auto_hwm_effective_rcvbuf
        } else {
            0
        },
        snapshot.auto_hwm_last_recalc_ms,
        snapshot.auto_hwm_send_blocked_ratio_ppm,
        snapshot.auto_hwm_deferred_sndhwm_bytes,
        snapshot.auto_hwm_deferred_rcvhwm_bytes,
        u8::from(snapshot.auto_hwm_deferred_sndhwm_valid),
        u8::from(snapshot.auto_hwm_deferred_rcvhwm_valid),
    );
}

pub fn wait_monitors_ready(monitors: &mut [SocketMonitor], per_monitor: usize, name: &str) {
    let deadline = Instant::now() + resolve_multi_connect_ready_timeout();
    let poller = Poller::new().expect("ready poller");
    let mut events = [PollEvent::default()];
    for monitor in monitors {
        poller
            .add_monitor(monitor, POLLIN, 0)
            .expect("monitor registration");
        for _ in 0..per_monitor {
            let wait = poll_timeout_until(deadline);
            assert!(
                wait > 0 && poller.wait(&mut events, wait).expect("monitor poll") > 0,
                "{name} connection-ready timeout"
            );
            let event = monitor
                .recv_with_flags(RecvFlags::DONT_WAIT)
                .expect("monitor receive")
                .expect("missing connection event");
            assert!(
                event.is_connection_ready(),
                "{name} unexpected monitor event"
            );
        }
        poller
            .remove_monitor(monitor)
            .expect("remove ready monitor");
        monitor.close().expect("close ready monitor");
    }
}

fn perf_context_with_env(primary_env: &str) -> Context {
    let ctx = Context::new().expect("context");
    ctx.options().set_blocky(false).expect("set blocky");
    ctx.options()
        .set_auto_hwm_enabled(resolve_auto_hwm_enabled())
        .expect("set auto hwm enabled");
    ctx.options()
        .set_core_hwm_profile(resolve_auto_hwm_profile())
        .expect("set auto hwm profile");
    let io_threads = std::env::var(primary_env)
        .ok()
        .or_else(|| std::env::var("PERF_IO_THREADS").ok())
        .or_else(|| std::env::var("PERF_MULTI_DEFAULT_IO_THREADS").ok())
        .or_else(|| std::env::var("PERF_DEFAULT_IO_THREADS").ok())
        .and_then(|value| value.parse::<i32>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(4);
    ctx.options()
        .set_io_threads(io_threads)
        .expect("set io threads");
    ctx
}

fn resolve_auto_hwm_enabled() -> bool {
    std::env::var("PERF_CTX_AUTO_HWM_ENABLE")
        .ok()
        .and_then(|value| value.parse::<i32>().ok())
        .map(|value| value != 0)
        .unwrap_or(true)
}

fn auto_hwm_profile_from_name(value: &str) -> AutoHwmProfile {
    match value {
        "compact" => AutoHwmProfile::Compact,
        "low_latency" | "low-latency" => AutoHwmProfile::LowLatency,
        "throughput" => AutoHwmProfile::Throughput,
        _ => AutoHwmProfile::Balanced,
    }
}

fn resolve_auto_hwm_profile() -> AutoHwmProfile {
    let value = std::env::var("PERF_MULTI_CTX_AUTO_HWM_PROFILE")
        .ok()
        .or_else(|| std::env::var("PERF_CTX_AUTO_HWM_PROFILE").ok())
        .or_else(|| std::env::var("PERF_AUTO_HWM_PROFILE").ok())
        .unwrap_or_default();
    auto_hwm_profile_from_name(value.trim())
}

pub fn perf_server_context() -> Context {
    perf_context_with_env("PERF_MULTI_SERVER_IO_THREADS")
}

pub fn perf_client_context() -> Context {
    perf_context_with_env("PERF_MULTI_CLIENT_IO_THREADS")
}

pub fn resolve_server_bind_endpoint(pattern: &str, transport: &str) -> Option<String> {
    let port = std::env::var("PERF_MULTI_SERVER_BIND_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(0);
    match transport {
        // C/Go multi runners bind locally and normalize the resolved client
        // endpoint to loopback. Keep the same endpoint contract on Windows;
        // handing a wildcard address to a DEALER client causes reconnects.
        "tcp" => Some(format!("tcp://127.0.0.1:{port}")),
        "tls" => Some(format!("tls://127.0.0.1:{port}")),
        "ws" => Some(format!("ws://127.0.0.1:{port}")),
        "wss" => Some(format!("wss://127.0.0.1:{port}")),
        "ipc" => Some(format!(
            "ipc:///tmp/zlink-rust-perf-server-{}-{}.ipc",
            std::process::id(),
            now_ns()
        )),
        _ => {
            emit_unsupported(pattern, transport, "unsupported_transport");
            None
        }
    }
}

pub fn benchmark_endpoint(pattern: &str, transport: &str, suffix: &str) -> Option<String> {
    match transport {
        "tcp" => Some(format!("tcp://127.0.0.1:{}", reserve_tcp_port())),
        "tls" => Some(format!("tls://127.0.0.1:{}", reserve_tcp_port())),
        "ws" => Some(format!("ws://127.0.0.1:{}", reserve_tcp_port())),
        "wss" => Some(format!("wss://127.0.0.1:{}", reserve_tcp_port())),
        "ipc" => Some(format!(
            "ipc:///tmp/zlink-rust-perf-{suffix}-{}-{}.ipc",
            std::process::id(),
            now_ns()
        )),
        _ => {
            emit_unsupported(pattern, transport, "unsupported_transport");
            None
        }
    }
}

fn reserve_tcp_port() -> u16 {
    let listener = try_reserve_tcp_port().expect("reserve tcp port");
    listener.local_addr().expect("reserved addr").port()
}

fn try_reserve_tcp_port() -> io::Result<std::net::TcpListener> {
    std::net::TcpListener::bind(("127.0.0.1", 0))
}

// -- Settings from env -------------------------------------------------------

pub struct MultiSettings {
    pub clients: usize,
    pub duration_seconds: u64,
    pub send_high_water_mark: u64,
    pub receive_high_water_mark: u64,
    pub send_timeout_ms: i32,
    pub receive_timeout_ms: i32,
}

impl MultiSettings {
    pub fn from_env() -> Self {
        Self {
            clients: env_or("PERF_MULTI_CLIENTS", 100),
            duration_seconds: env_or("PERF_MULTI_DURATION_SECONDS", 5) as u64,
            send_high_water_mark: env_or_u64("PERF_MULTI_SNDHWM", env_or_u64("PERF_MULTI_HWM", 0)),
            receive_high_water_mark: env_or_u64(
                "PERF_MULTI_RCVHWM",
                env_or_u64("PERF_MULTI_HWM", 0),
            ),
            send_timeout_ms: env_or("PERF_MULTI_SNDTIMEO_MS", DEFAULT_TIMEOUT_MS)
                .try_into()
                .expect("PERF_MULTI_SNDTIMEO_MS exceeds Core milliseconds"),
            receive_timeout_ms: env_or("PERF_MULTI_RCVTIMEO_MS", DEFAULT_TIMEOUT_MS)
                .try_into()
                .expect("PERF_MULTI_RCVTIMEO_MS exceeds Core milliseconds"),
        }
    }
}

// C perf_multi_runtime.hpp bench_manual_socket_overrides_allowed(): numeric
// SNDHWM/RCVHWM only applied when the operator opts in; default path applies
// no numeric HWM (context auto-HWM governs).
fn manual_socket_overrides_allowed() -> bool {
    std::env::var("PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES")
        .ok()
        .or_else(|| std::env::var("PERF_ALLOW_MANUAL_SOCKET_OVERRIDES").ok())
        .map(|v| v == "1")
        .unwrap_or(false)
}

pub trait MultiSocketHwmOptions {
    fn set_send_high_water_mark(&self, hwm: u64) -> Result<(), ZlinkError>;
    fn set_receive_high_water_mark(&self, hwm: u64) -> Result<(), ZlinkError>;
}

macro_rules! impl_multi_socket_hwm_options {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl MultiSocketHwmOptions for $ty {
                fn set_send_high_water_mark(&self, hwm: u64) -> Result<(), ZlinkError> {
                    Ok(self.common_options().set_send_high_water_mark(hwm)?)
                }
                fn set_receive_high_water_mark(&self, hwm: u64) -> Result<(), ZlinkError> {
                    Ok(self.common_options().set_receive_high_water_mark(hwm)?)
                }
            }
        )+
    };
}

impl_multi_socket_hwm_options!(
    PairSocket,
    PubSocket,
    DealerSocket,
    RouterSocket,
    StreamSocket,
    SubSocket
);

// C perf_multi_runtime.hpp apply_benchmark_hwm(): gated behind manual-override
// flag; only applies positive HWM values.
pub fn apply_multi_hwm<O: MultiSocketHwmOptions>(opts: &O, settings: &MultiSettings) {
    if !manual_socket_overrides_allowed() {
        return;
    }
    if settings.send_high_water_mark > 0 {
        opts.set_send_high_water_mark(settings.send_high_water_mark)
            .expect("sndhwm");
    }
    if settings.receive_high_water_mark > 0 {
        opts.set_receive_high_water_mark(settings.receive_high_water_mark)
            .expect("rcvhwm");
    }
}

pub fn resolve_multi_connect_ready_timeout() -> Duration {
    Duration::from_millis(env_or_multi(
        "PERF_MULTI_CONNECT_READY_TIMEOUT_MS",
        "PERF_CONNECT_READY_TIMEOUT_MS",
        DEFAULT_MULTI_CONNECT_READY_TIMEOUT_MS,
    ) as u64)
}

pub fn resolve_multi_monitor_hwm_bytes() -> u64 {
    let primary = std::env::var("PERF_MULTI_MONITOR_HWM_BYTES").ok();
    let fallback = std::env::var("PERF_MONITOR_HWM_BYTES").ok();
    resolve_nonnegative_u64(
        primary.as_deref(),
        fallback.as_deref(),
        DEFAULT_MULTI_MONITOR_HWM_BYTES,
    )
}

pub fn resolve_multi_reqrep_timeout() -> Duration {
    Duration::from_millis(env_or("PERF_MULTI_REQREP_TIMEOUT_MS", DEFAULT_TIMEOUT_MS).max(1) as u64)
}

pub fn resolve_multi_reqrep_drain_timeout(request_timeout: Duration) -> Duration {
    resolve_multi_send_drain_timeout().max(request_timeout * 4)
}

pub fn resolve_multi_send_drain_timeout() -> Duration {
    Duration::from_millis(env_or_u64("PERF_MULTI_SEND_DRAIN_TIMEOUT_MS", 5_000).max(1))
}

pub fn poll_timeout_until(deadline: Instant) -> i64 {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return 0;
    }
    remaining.as_millis().max(1).min(i64::MAX as u128) as i64
}

fn env_or_multi(primary: &str, fallback_name: &str, default: usize) -> usize {
    std::env::var(primary)
        .ok()
        .or_else(|| std::env::var(fallback_name).ok())
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_or(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_or_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn resolve_nonnegative_u64(primary: Option<&str>, fallback: Option<&str>, default: u64) -> u64 {
    primary
        .filter(|value| !value.is_empty())
        .or_else(|| fallback.filter(|value| !value.is_empty()))
        .filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

// -- CLI parsing for server/client binaries ----------------------------------

pub struct MultiArgs {
    pub transport: String,
    pub msg_size: usize,
    pub endpoint: String, // client only
}

impl MultiArgs {
    pub fn parse() -> Self {
        let args: Vec<String> = std::env::args().collect();
        let mut transport = "tcp".to_string();
        let mut msg_size: usize = 64;
        let mut endpoint = String::new();
        let mut index = 1;

        if args.len() >= 4
            && !args[1].starts_with('-')
            && !args[2].starts_with('-')
            && !args[3].starts_with('-')
        {
            if args.len() >= 5 && !args[4].starts_with('-') {
                transport = args[2].clone();
                msg_size = args[3].parse().unwrap();
                endpoint = args[4].clone();
                index = 5;
            } else {
                transport = args[1].clone();
                msg_size = args[2].parse().unwrap();
                endpoint = args[3].clone();
                index = 4;
            }
        } else if args.len() >= 3 && !args[1].starts_with('-') && !args[2].starts_with('-') {
            transport = args[1].clone();
            msg_size = args[2].parse().unwrap();
            index = 3;
        }

        while index < args.len() {
            match args[index].as_str() {
                "--transport" if index + 1 < args.len() => {
                    transport = args[index + 1].clone();
                    index += 2;
                }
                "--msg-size" if index + 1 < args.len() => {
                    msg_size = args[index + 1].parse().unwrap();
                    index += 2;
                }
                "--endpoint" if index + 1 < args.len() => {
                    endpoint = args[index + 1].clone();
                    index += 2;
                }
                _ => {
                    index += 1;
                }
            }
        }

        Self {
            transport,
            msg_size,
            endpoint,
        }
    }
}

// -- Wait for stdin phase control (server-side) ------------------------------

pub fn is_start_command(line: &str, msg_size: usize) -> bool {
    line.trim() == format!("START,{msg_size}")
}

pub fn wait_for_start_stdin(msg_size: usize) -> bool {
    use std::io::BufRead;
    let stdin = std::io::stdin();
    for line in stdin.lock().lines() {
        match line {
            Ok(line) if matches!(line.trim(), "STOP" | "QUIT") => return false,
            Ok(line) if is_start_command(&line, msg_size) => return true,
            Err(_) => return false,
            _ => {}
        }
    }
    false
}

pub fn wait_for_stop_stdin() {
    use std::io::BufRead;
    let stdin = std::io::stdin();
    for line in stdin.lock().lines() {
        match line {
            Ok(l) if l.trim() == "STOP" || l.trim() == "QUIT" => break,
            Err(_) => break,
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn stream_start_command_requires_exact_size() {
        assert!(is_start_command("START,1024", 1024));
        assert!(is_start_command(" START,1024 ", 1024));
        assert!(!is_start_command("START,256", 1024));
        assert!(!is_start_command("STOP", 1024));
    }

    struct ManualFutureState {
        output: usize,
        ready: AtomicBool,
        polls: AtomicUsize,
        drops: AtomicUsize,
        waker: Mutex<Option<Waker>>,
    }

    impl ManualFutureState {
        fn new(output: usize) -> Arc<Self> {
            Arc::new(Self {
                output,
                ready: AtomicBool::new(false),
                polls: AtomicUsize::new(0),
                drops: AtomicUsize::new(0),
                waker: Mutex::new(None),
            })
        }

        fn complete(&self) {
            self.ready.store(true, Ordering::Release);
            if let Some(waker) = self
                .waker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .as_ref()
                .cloned()
            {
                waker.wake_by_ref();
            }
        }

        fn stored_waker(&self) -> Waker {
            self.waker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .as_ref()
                .expect("future was not polled")
                .clone()
        }
    }

    struct ManualFuture {
        state: Arc<ManualFutureState>,
    }

    impl ManualFuture {
        fn new(state: Arc<ManualFutureState>) -> Self {
            Self { state }
        }
    }

    impl Future for ManualFuture {
        type Output = usize;

        fn poll(self: Pin<&mut Self>, context: &mut TaskContext<'_>) -> Poll<Self::Output> {
            self.state.polls.fetch_add(1, Ordering::Relaxed);
            if self.state.ready.load(Ordering::Acquire) {
                Poll::Ready(self.state.output)
            } else {
                *self
                    .state
                    .waker
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                    Some(context.waker().clone());
                Poll::Pending
            }
        }
    }

    impl Drop for ManualFuture {
        fn drop(&mut self) {
            self.state.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct SelfWakeFuture {
        output: usize,
        polls: Arc<AtomicUsize>,
    }

    impl Future for SelfWakeFuture {
        type Output = usize;

        fn poll(self: Pin<&mut Self>, context: &mut TaskContext<'_>) -> Poll<Self::Output> {
            if self.polls.fetch_add(1, Ordering::Relaxed) == 0 {
                context.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(self.output)
            }
        }
    }

    struct BoundaryWakeState {
        ready: AtomicBool,
        polls: AtomicUsize,
        waker: Mutex<Option<Waker>>,
        start_wake: Barrier,
        wake_finished: Barrier,
    }

    impl BoundaryWakeState {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                ready: AtomicBool::new(false),
                polls: AtomicUsize::new(0),
                waker: Mutex::new(None),
                start_wake: Barrier::new(2),
                wake_finished: Barrier::new(2),
            })
        }

        fn stored_waker(&self) -> Waker {
            self.waker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .as_ref()
                .expect("future was not polled")
                .clone()
        }
    }

    struct BoundaryWakeFuture {
        state: Arc<BoundaryWakeState>,
    }

    impl Future for BoundaryWakeFuture {
        type Output = usize;

        fn poll(self: Pin<&mut Self>, context: &mut TaskContext<'_>) -> Poll<Self::Output> {
            let poll = self.state.polls.fetch_add(1, Ordering::Relaxed) + 1;
            *self
                .state
                .waker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(context.waker().clone());

            if poll == 2 {
                self.state.start_wake.wait();
                self.state.wake_finished.wait();
            }

            if self.state.ready.load(Ordering::Acquire) {
                Poll::Ready(7)
            } else {
                Poll::Pending
            }
        }
    }

    #[test]
    fn concurrent_tasks_preserve_self_wake_from_pending_poll() {
        let polls = Arc::new(AtomicUsize::new(0));
        let mut tasks = ConcurrentTasks::new(0);
        let slot = tasks.push(SelfWakeFuture {
            output: 11,
            polls: Arc::clone(&polls),
        });

        assert!(tasks.poll_ready().is_empty());
        assert_eq!(polls.load(Ordering::Relaxed), 1);
        assert_eq!(tasks.poll_ready(), vec![(slot, 11)]);
        assert_eq!(polls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn concurrent_tasks_preserve_thread_wake_across_poll_boundary() {
        let state = BoundaryWakeState::new();
        let mut tasks = ConcurrentTasks::new(0);
        let slot = tasks.push(BoundaryWakeFuture {
            state: Arc::clone(&state),
        });

        assert!(tasks.poll_ready().is_empty());
        let worker_waker = state.stored_waker();
        worker_waker.wake_by_ref();

        let worker_state = Arc::clone(&state);
        let worker = thread::spawn(move || {
            worker_state.start_wake.wait();
            worker_waker.wake_by_ref();
            worker_state.wake_finished.wait();
        });

        assert!(tasks.poll_ready().is_empty());
        assert_eq!(state.polls.load(Ordering::Relaxed), 2);
        state.ready.store(true, Ordering::Release);
        assert_eq!(tasks.poll_ready(), vec![(slot, 7)]);
        worker.join().expect("wake worker panicked");
    }

    #[test]
    fn concurrent_tasks_poll_only_new_or_woken_slots() {
        let first = ManualFutureState::new(10);
        let second = ManualFutureState::new(20);
        let mut tasks = ConcurrentTasks::new(0);
        let first_slot = tasks.push(ManualFuture::new(Arc::clone(&first)));
        let second_slot = tasks.push(ManualFuture::new(Arc::clone(&second)));

        assert!(tasks.poll_ready().is_empty());
        assert_eq!(first.polls.load(Ordering::Relaxed), 1);
        assert_eq!(second.polls.load(Ordering::Relaxed), 1);
        assert!(tasks.poll_ready().is_empty());
        assert_eq!(first.polls.load(Ordering::Relaxed), 1);
        assert_eq!(second.polls.load(Ordering::Relaxed), 1);

        second.complete();
        second.stored_waker().wake_by_ref();
        assert_eq!(tasks.poll_ready(), vec![(second_slot, 20)]);
        assert_eq!(first.polls.load(Ordering::Relaxed), 1);
        assert_eq!(second.polls.load(Ordering::Relaxed), 2);
        assert!(tasks.is_pending(first_slot));
        assert!(!tasks.is_pending(second_slot));
    }

    #[test]
    fn concurrent_tasks_reuse_slots_and_ignore_stale_wakes() {
        let first = ManualFutureState::new(1);
        let mut tasks = ConcurrentTasks::new(0);
        let slot = tasks.push(ManualFuture::new(Arc::clone(&first)));
        assert!(tasks.poll_ready().is_empty());
        let stale_waker = first.stored_waker();
        first.complete();
        assert_eq!(tasks.poll_ready(), vec![(slot, 1)]);

        let second = ManualFutureState::new(2);
        assert_eq!(tasks.push(ManualFuture::new(Arc::clone(&second))), slot);
        assert!(tasks.poll_ready().is_empty());
        assert_eq!(second.polls.load(Ordering::Relaxed), 1);

        stale_waker.wake_by_ref();
        assert!(tasks.poll_ready().is_empty());
        assert_eq!(second.polls.load(Ordering::Relaxed), 1);

        second.complete();
        assert_eq!(tasks.poll_ready(), vec![(slot, 2)]);
    }

    #[test]
    fn concurrent_tasks_drop_completed_and_cancelled_futures_once() {
        let completed = ManualFutureState::new(1);
        completed.ready.store(true, Ordering::Release);
        let cancelled = ManualFutureState::new(2);

        {
            let mut tasks = ConcurrentTasks::new(2);
            tasks.insert(1, ManualFuture::new(Arc::clone(&completed)));
            assert_eq!(tasks.push(ManualFuture::new(Arc::clone(&cancelled))), 0);
            assert_eq!(tasks.poll_ready().len(), 1);
            assert_eq!(completed.drops.load(Ordering::Relaxed), 1);
            assert_eq!(cancelled.drops.load(Ordering::Relaxed), 0);
            assert!(tasks.any_pending());
        }

        assert_eq!(completed.drops.load(Ordering::Relaxed), 1);
        assert_eq!(cancelled.drops.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn rtt_metrics_count_active_headers_without_invalid_timestamp_samples() {
        for sent in [0, u64::MAX, 101] {
            let mut payload = vec![0; 64];
            encode_header_at(&mut payload, PHASE_ACTIVE, 64, 1, sent);
            let mut stats = LatencyStats::with_sample_cap(8);
            record_measurement_receive(&payload, 64, 100, 101, None, ReceivePath::Echo, &mut stats);
            let result = stats.finish();
            assert_eq!(result.count, 1);
            assert_eq!(result.latency_count, 0);
            assert!(!result.is_valid());
        }
    }

    #[test]
    fn rtt_metrics_record_one_way_half_of_a_valid_round_trip() {
        let mut payload = vec![0; 64];
        encode_header_at(&mut payload, PHASE_LATENCY, 64, 1, 100);
        let mut stats = LatencyStats::with_sample_cap(8);
        assert!(
            record_measurement_receive(
                &payload,
                64,
                120,
                200,
                Some(100),
                ReceivePath::Echo,
                &mut stats,
            )
            .unwrap()
        );
        let result = stats.finish();
        assert_eq!(result.count, 1);
        assert_eq!(result.latency_count, 1);
        assert_eq!(result.mean_ns, 10.0);
        assert!(result.is_valid());
    }

    #[test]
    fn paced_echo_samples_use_send_time_even_during_drain() {
        let mut stats = LatencyStats::with_sample_cap(4);
        let mut data = [0; 64];
        for sent in [99, 100, 199, 200] {
            encode_header_at(&mut data, PHASE_LATENCY, 64, 1, sent);
            assert_eq!(
                record_measurement_receive(
                    &data,
                    64,
                    210,
                    200,
                    Some(100),
                    ReceivePath::Echo,
                    &mut stats
                ),
                Some(false)
            );
        }
        assert_eq!(stats.finish().latency_count, 2);
    }

    #[test]
    fn latency_reservoir_bounds_percentile_memory_but_keeps_exact_mean() {
        let mut stats = LatencyStats::with_sample_cap(4);
        for sample in 0..100 {
            stats.record_ns(sample as f64);
        }
        assert_eq!(stats.samples.len(), 4);

        let result = stats.finish();
        assert_eq!(result.count, 100);
        assert_eq!(result.latency_count, 100);
        assert_eq!(result.mean_ns, 49.5);
        assert!(result.is_valid());
    }

    #[test]
    fn zero_sample_cap_falls_back_to_exact_mean_for_percentiles() {
        let mut stats = LatencyStats::with_sample_cap(0);
        stats.record_ns(10.0);
        stats.record_ns(30.0);

        let result = stats.finish();
        assert_eq!(result.mean_ns, 20.0);
        assert_eq!(result.p95_ns, 20.0);
        assert_eq!(result.p99_ns, 20.0);
        assert!(result.is_valid());
    }

    #[test]
    fn canonical_sendsend_patterns_use_round_trip_bandwidth() {
        let stats = StatsResult {
            count: 10,
            latency_count: 10,
            p50_ns: 1.0,
            mean_ns: 1.0,
            p95_ns: 1.0,
            p99_ns: 1.0,
        };
        for pattern in ["DEALER_ROUTER_SENDSEND", "ROUTER_ROUTER_SENDSEND"] {
            let result = build_phase_result(pattern, 100, 2, &stats);
            assert_eq!(result.throughput, 5.0);
            assert_eq!(result.bandwidth, 0.001);
        }
    }

    #[test]
    fn percentile_uses_linear_interpolation() {
        assert_eq!(percentile(&[0.0, 100.0], 0.95), 95.0);
    }

    #[test]
    fn auto_hwm_profile_names_match_perf_policy() {
        assert_eq!(
            auto_hwm_profile_from_name("compact"),
            AutoHwmProfile::Compact
        );
        assert_eq!(
            auto_hwm_profile_from_name("low_latency"),
            AutoHwmProfile::LowLatency
        );
        assert_eq!(
            auto_hwm_profile_from_name("low-latency"),
            AutoHwmProfile::LowLatency
        );
        assert_eq!(
            auto_hwm_profile_from_name("throughput"),
            AutoHwmProfile::Throughput
        );
        assert_eq!(
            auto_hwm_profile_from_name("unknown"),
            AutoHwmProfile::Balanced
        );
    }

    #[test]
    fn monitor_hwm_is_nonnegative_and_has_exact_multi_default() {
        assert_eq!(
            resolve_nonnegative_u64(None, None, DEFAULT_MULTI_MONITOR_HWM_BYTES),
            4_096_000
        );
        assert_eq!(
            resolve_nonnegative_u64(Some("12345"), Some("67890"), 1),
            12_345
        );
        assert_eq!(resolve_nonnegative_u64(Some("0"), None, 1), 0);
        assert_eq!(resolve_nonnegative_u64(Some(""), Some("67890"), 1), 67_890);
        assert_eq!(resolve_nonnegative_u64(Some("-1"), Some("67890"), 1), 1);
        assert_eq!(resolve_nonnegative_u64(Some("+1"), None, 99), 99);
        assert_eq!(
            resolve_nonnegative_u64(Some("18446744073709551616"), None, 99),
            99
        );
        assert_eq!(resolve_nonnegative_u64(Some("invalid"), None, 99), 99);
    }

    #[test]
    fn connect_ready_timeout_default_matches_multi_policy() {
        assert_eq!(DEFAULT_MULTI_CONNECT_READY_TIMEOUT_MS, 10_000);
    }
}
