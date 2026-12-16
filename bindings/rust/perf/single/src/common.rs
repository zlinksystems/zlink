//! Shared setup, batch progression, and metrics for single socket benchmarks.
use std::path::Path;
#[path = "../../concurrent_tasks.rs"]
mod concurrent_tasks;
type ReplyTasks = concurrent_tasks::ConcurrentTasks<
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<Message>, ZlinkError>> + Send>>,
>;
use std::time::Duration;

use zlink::{
    Context, DealerSocket, Message, Monitorable, POLLCOMPLETION, POLLIN, PairSocket, PollEvent,
    Poller, PubSocket, Received, RecvFlags, RequestSubmission, RouterSocket, SocketMonitor,
    SocketMonitorEventMask, SocketMonitorOpenOptions, SubSocket, SubmitResult, ZlinkError,
};

// -- Metric header (29 bytes) ------------------------------------------------
// Layout matches doc/perf/PERF_POLICY.md:
//   [0..4]   magic      u32 LE  0x5A4C4E4B ("ZLNK")
//   [4..8]   run_id     u32 LE
//   [8]      phase      u8      (0=warmup, 1=active)
//   [9..13]  msg_size   u32 LE
//   [13..21] seq        u64 LE
//   [21..29] sent_ts_ns i64 LE  (host monotonic nanoseconds)

const HEADER_SIZE: usize = 29;
const MAGIC: u32 = 0x5A4C_4E4B; // "ZLNK"
const PHASE_WARMUP: u8 = 0;
const PHASE_ACTIVE: u8 = 1;
const BENCHMARK_RUN_ID: u32 = 1;

// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3
const SINGLE_WARMUP_MS: &str = include_str!("../warmup_ms");
// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3
const SINGLE_BATCH_BYTE_BUDGET: usize = 4 * 1024 * 1024;
// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3
const SINGLE_BATCH_MAX: usize = 1024;
// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 (PR #6743)
const SINGLE_REQREP_BATCH: [(usize, usize); 6] = [
    (64, SINGLE_BATCH_MAX),
    (256, SINGLE_BATCH_MAX),
    (1024, SINGLE_BATCH_MAX),
    (4096, 466),
    (16384, 7),
    (65536, 1),
];
// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2
const SINGLE_SOCKET_TIMEOUT_MS: &str = include_str!("../socket_timeout_ms");
// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2
const SINGLE_PUBSUB_READY_SETTLE_MS: u64 = 1000;
// doc/perf/PERF_SINGLE_TEST_POLICY.md §2 (ready phase)
const CONNECT_READY_TIMEOUT_MS: u64 = 1000;

fn encode_header(buf: &mut [u8], phase: u8, msg_size: u32, seq: u64, sent_at: u64) {
    buf[0..4].copy_from_slice(&MAGIC.to_le_bytes());
    buf[4..8].copy_from_slice(&BENCHMARK_RUN_ID.to_le_bytes());
    buf[8] = phase;
    buf[9..13].copy_from_slice(&msg_size.to_le_bytes());
    buf[13..21].copy_from_slice(&seq.to_le_bytes());
    buf[21..29].copy_from_slice(&(sent_at as i64).to_le_bytes());
}

fn active_timestamp(parts: &[Message], expected_size: usize, expected_parts: usize) -> Option<u64> {
    if parts.len() != expected_parts || (expected_parts == 2 && !parts[1].is_empty()) {
        return None;
    }
    let data = parts[0].as_bytes();
    if data.len() != expected_size
        || data.len() < HEADER_SIZE
        || u32::from_le_bytes(data[0..4].try_into().unwrap()) != MAGIC
        || u32::from_le_bytes(data[4..8].try_into().unwrap()) != BENCHMARK_RUN_ID
        || data[8] != PHASE_ACTIVE
        || u32::from_le_bytes(data[9..13].try_into().unwrap()) as usize != expected_size
    {
        return None;
    }
    u64::try_from(i64::from_le_bytes(data[21..29].try_into().unwrap())).ok()
}

#[macro_export]
macro_rules! perf_terminal {
    ($operation:expr, $payload:expr, $terminal:ident, $part_count:expr) => {{
        let operation = $operation.message($payload);
        if $part_count == 2 {
            operation
                .message(zlink::Message::new().expect("empty measurement tail"))
                .$terminal()
        } else {
            operation.$terminal()
        }
    }};
}

fn now_ns() -> u64 {
    let mut value = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // CLOCK_MONOTONIC is the monotonic clock used for timestamps and the active window.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut value) };
    assert_eq!(result, 0, "clock_gettime(CLOCK_MONOTONIC) failed");
    (value.tv_sec as u64) * 1_000_000_000 + value.tv_nsec as u64
}

struct TlsPaths {
    cert: String,
    key: String,
    ca: String,
}

pub trait RawSocket: Monitorable + zlink::Pollable {
    fn options(&self) -> zlink::CommonSocketOptions<'_>;
    fn bind_endpoint(&self, endpoint: &str) -> Result<(), ZlinkError>;
    fn connect_endpoint(&self, endpoint: &str) -> Result<(), ZlinkError>;
    fn resolved_endpoint(&self) -> Option<String>;
    fn set_tls_cert(&self, cert: &str) -> Result<(), ZlinkError>;
    fn set_tls_key(&self, key: &str) -> Result<(), ZlinkError>;
    fn set_tls_ca(&self, ca: &str) -> Result<(), ZlinkError>;
    fn set_tls_hostname(&self, hostname: &str) -> Result<(), ZlinkError>;
    fn set_tls_trust_system(&self, trust_system: bool) -> Result<(), ZlinkError>;
}

macro_rules! impl_raw_socket {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl RawSocket for $ty {
                fn options(&self) -> zlink::CommonSocketOptions<'_> {
                    self.common_options()
                }
                fn bind_endpoint(&self, endpoint: &str) -> Result<(), ZlinkError> {
                    Ok(self.bind(endpoint)?)
                }
                fn connect_endpoint(&self, endpoint: &str) -> Result<(), ZlinkError> {
                    Ok(self.connect(endpoint)?)
                }
                fn resolved_endpoint(&self) -> Option<String> {
                    self.last_endpoint().ok()
                }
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

impl_raw_socket!(PairSocket, PubSocket, DealerSocket, RouterSocket, SubSocket);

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

fn resolve_perf_tls_paths() -> Option<TlsPaths> {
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

fn setup_raw_tls_server<S: RawSocket>(socket: &S, tls: &TlsPaths) -> Result<(), ZlinkError> {
    socket.set_tls_cert(&tls.cert)?;
    socket.set_tls_key(&tls.key)?;
    Ok(())
}

fn setup_raw_tls_client<S: RawSocket>(socket: &S, tls: &TlsPaths) -> Result<(), ZlinkError> {
    socket.set_tls_ca(&tls.ca)?;
    socket.set_tls_hostname("localhost")?;
    socket.set_tls_trust_system(false)?;
    Ok(())
}

pub fn connect_pair(
    pattern: &str,
    config: &PerfConfig,
    binder: &impl RawSocket,
    connector: &impl RawSocket,
    routing_activity: bool,
) -> bool {
    let Some(endpoint) = endpoint(&config.transport, &pattern.to_ascii_lowercase()) else {
        println!("UNSUPPORTED,rust,{pattern},{}", config.transport);
        return false;
    };

    let publish = pattern == "PUBSUB";
    let allow_manual =
        std::env::var("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES").as_deref() == Ok("1");
    configure_socket(&binder.options(), allow_manual);
    configure_socket(&connector.options(), allow_manual);
    if matches!(config.transport.as_str(), "tls" | "wss") {
        let tls = resolve_perf_tls_paths().expect("TLS certs not found");
        setup_raw_tls_server(binder, &tls).expect("binder TLS");
        setup_raw_tls_client(connector, &tls).expect("connector TLS");
    }

    binder.bind_endpoint(&endpoint).expect("bind");
    let mut binder_monitor = open_ready_monitor(binder);
    let mut connector_monitor = open_ready_monitor(connector);
    connector
        .connect_endpoint(&binder.resolved_endpoint().unwrap_or(endpoint))
        .expect("connect");

    wait_monitor_ready(&binder_monitor, binder, routing_activity, "binder");
    wait_monitor_ready(
        &connector_monitor,
        connector,
        pattern.starts_with("ROUTER_ROUTER"),
        "connector",
    );
    binder_monitor.close().expect("close binder monitor");
    connector_monitor.close().expect("close connector monitor");

    if publish {
        let settle = env_or_u64(
            "PERF_SINGLE_PUBSUB_READY_SETTLE_MS",
            SINGLE_PUBSUB_READY_SETTLE_MS,
        );
        std::thread::sleep(Duration::from_millis(settle));
    }
    let (sender, receiver): (&dyn RawSocket, &dyn RawSocket) = if publish {
        (binder, connector)
    } else {
        (connector, binder)
    };
    for (role, socket) in [("sender", sender), ("receiver", receiver)] {
        let (sndhwm, rcvhwm) = read_hwm(&socket.options(), role, allow_manual);
        eprintln!("SOCKET_OPTIONS,{role},{sndhwm},{rcvhwm},{}", config.batch);
    }
    true
}

fn open_ready_monitor(socket: &dyn Monitorable) -> SocketMonitor {
    SocketMonitor::open_with_options(
        socket,
        SocketMonitorOpenOptions {
            events: SocketMonitorEventMask::CONNECTION_READY,
            ..Default::default()
        },
    )
    .expect("connection-ready monitor")
}

fn wait_monitor_ready(
    monitor: &SocketMonitor,
    socket: &dyn zlink::Pollable,
    routing_activity: bool,
    name: &str,
) {
    let poller = Poller::new().expect("ready poller");
    poller
        .add_monitor(monitor, POLLIN, 0)
        .expect("poll ready monitor");
    if routing_activity {
        // ROUTER may need socket activity to process the routing handshake.
        poller
            .add_socket(socket, POLLIN, 1)
            .expect("poll routing activity");
    }
    let timeout = env_or_u64("PERF_CONNECT_READY_TIMEOUT_MS", CONNECT_READY_TIMEOUT_MS);
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout);
    let mut events = [PollEvent::default(); 2];
    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(!remaining.is_zero(), "{name} connection-ready timeout");
        let ready = poller
            .wait(&mut events, remaining.as_millis().max(1) as i64)
            .expect("wait for connection ready");
        if events[..ready].iter().any(|event| event.slot == 0)
            && monitor
                .recv()
                .expect("receive ready event")
                .is_connection_ready()
        {
            return;
        }
    }
}

pub fn perf_context() -> Context {
    let ctx = Context::new().expect("context");
    let options = ctx.options();
    options.set_blocky(false).expect("set blocky");
    options
        .set_io_threads(
            env_or_u64("PERF_IO_THREADS", 1)
                .try_into()
                .expect("I/O threads"),
        )
        .expect("set I/O threads");
    options
        .set_auto_hwm_enabled(false)
        .expect("disable auto HWM");
    if let Ok(value) = std::env::var("PERF_MAX_SOCKETS") {
        options
            .set_max_sockets(value.parse().expect("max sockets"))
            .expect("set max sockets");
    }
    ctx
}

fn configure_socket(options: &zlink::CommonSocketOptions<'_>, allow_manual: bool) {
    let (sndhwm, rcvhwm) = if allow_manual {
        let hwm = env_or_u64("PERF_SINGLE_HWM", 0);
        (
            env_or_u64("PERF_SINGLE_SNDHWM", hwm),
            env_or_u64("PERF_SINGLE_RCVHWM", hwm),
        )
    } else {
        (0, 0)
    };
    options
        .set_send_high_water_mark(sndhwm)
        .expect("set SNDHWM");
    options
        .set_receive_high_water_mark(rcvhwm)
        .expect("set RCVHWM");
    options
        .set_linger(Some(Duration::ZERO))
        .expect("set linger");
    options
        .set_send_timeout(Some(Duration::from_millis(socket_timeout_ms(
            "PERF_SINGLE_SNDTIMEO_MS",
            None,
        ))))
        .expect("set send timeout");
    options
        .set_receive_timeout(None)
        .expect("set blocking receive timeout");
}

fn read_hwm(
    options: &zlink::CommonSocketOptions<'_>,
    role: &str,
    allow_manual: bool,
) -> (u64, u64) {
    let sndhwm = options.send_high_water_mark().expect("read SNDHWM");
    let rcvhwm = options.receive_high_water_mark().expect("read RCVHWM");
    if !allow_manual {
        assert_eq!((sndhwm, rcvhwm), (0, 0), "{role} SNDHWM/RCVHWM readback");
    }
    (sndhwm, rcvhwm)
}

#[test]
#[should_panic(expected = "sender SNDHWM/RCVHWM readback")]
fn nonzero_hwm_requires_manual_override() {
    let ctx = Context::new().expect("context");
    let socket = ctx.create_pair_socket().expect("socket");
    let options = socket.options();
    options.set_send_high_water_mark(7).expect("set SNDHWM");
    options.set_receive_high_water_mark(0).expect("set RCVHWM");
    assert_eq!(read_hwm(&options, "sender", true), (7, 0));
    read_hwm(&options, "sender", false);
}

pub fn pubsub_no_drop() -> bool {
    env_or_u64("PERF_SINGLE_PUBSUB_XPUB_NODROP", 1) != 0
}

pub const SENDER_ID: &[u8] = b"SENDER";

pub struct BatchReceiver<'a> {
    options: zlink::CommonSocketOptions<'a>,
    timeout_ms: i64,
}

impl<'a> BatchReceiver<'a> {
    pub fn new(socket: &'a dyn RawSocket, publish: bool) -> Self {
        let timeout_ms = socket_timeout_ms("PERF_SINGLE_RCVTIMEO_MS", None);
        let timeout_ms = if publish {
            socket_timeout_ms("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", Some(timeout_ms))
        } else {
            timeout_ms
        };
        Self {
            options: socket.options(),
            timeout_ms: timeout_ms
                .try_into()
                .expect("receive timeout in milliseconds"),
        }
    }

    pub fn receive(
        &mut self,
        first: bool,
        active_deadline: Option<u64>,
        mut receive: impl FnMut(RecvFlags) -> Result<bool, zlink::RecvError>,
    ) {
        if first && batch_wait_ms(active_deadline, self.timeout_ms) < 0 {
            assert!(receive(RecvFlags::NONE).expect("blocking first receive"));
            return;
        }
        // Queued messages can finish the batch even after its wait budget expires.
        if receive(RecvFlags::DONT_WAIT).expect("drain batch") {
            return;
        }
        let wait_ms = batch_wait_ms(active_deadline, self.timeout_ms);
        if wait_ms < 0 {
            assert!(receive(RecvFlags::NONE).expect("blocking batch receive"));
        } else {
            assert!(wait_ms != 0, "batch finish receive timed out");
            self.options
                .set_receive_timeout(Some(Duration::from_millis(wait_ms as u64)))
                .expect("configure batch finish timeout");
            let result = receive(RecvFlags::NONE);
            self.options
                .set_receive_timeout(None)
                .expect("restore blocking receive");
            assert!(
                result.expect("batch finish receive"),
                "batch finish receive timed out"
            );
        }
    }
}

// §2: all receives and completions share the budget measured from the active deadline.
fn batch_wait_ms(active_deadline: Option<u64>, timeout_ms: i64) -> i64 {
    let Some(deadline) = active_deadline else {
        return -1;
    };
    let now = now_ns();
    if now < deadline {
        return -1;
    }
    let budget_ns = (timeout_ms as u64).saturating_mul(1_000_000);
    let remaining_ns = budget_ns.saturating_sub(now - deadline);
    (remaining_ns / 1_000_000) as i64
}

#[test]
fn remaining_submillisecond_budget_must_not_block() {
    let deadline = now_ns() - 500_000;
    assert_eq!(batch_wait_ms(Some(deadline), 1), 0);
}

fn wait_for_batch(poller: &Poller, events: &mut [PollEvent], timeout_ms: i64) {
    let ready = poller.wait(events, timeout_ms).expect("wait for batch");
    assert!(ready > 0, "batch finish receive timed out");
}

fn drain_replies(
    requests: &mut ReplyTasks,
    poller: &Poller,
    events: &mut [PollEvent],
    active_deadline: Option<u64>,
    timeout_ms: i64,
    mut record: impl FnMut(&[Message]),
) {
    while requests.any_pending() {
        // Even after the budget expires, pull completions already queued at Core.
        let wait = batch_wait_ms(active_deadline, timeout_ms);
        wait_for_batch(poller, events, wait);
        requests.poll_ready_with(|_, result| record(&result.expect("request completion")));
    }
}

#[test]
fn active_first_and_remaining_receives_wait_past_rcvtimeo_for_data() {
    let ctx = Context::new().expect("context");
    let socket = ctx.create_pair_socket().expect("receiver");
    let sender = ctx.create_pair_socket().expect("sender");
    let endpoint = "inproc://single-active-receive-test";
    socket.bind(endpoint).expect("bind");
    sender.connect(endpoint).expect("connect");
    let mut receiver = BatchReceiver::new(&socket, false);
    receiver.timeout_ms = 1;
    let mut received = Received::empty();

    std::thread::scope(|scope| {
        let (request_send, send_requests) = std::sync::mpsc::channel();
        scope.spawn(move || {
            for () in send_requests.iter().take(2) {
                std::thread::sleep(Duration::from_millis(20));
                sender
                    .send()
                    .message(Message::try_from(b"active").expect("payload"))
                    .submit_sync()
                    .expect("send");
            }
        });

        for first in [true, false] {
            request_send.send(()).expect("schedule send");
            receiver.receive(first, Some(u64::MAX), |flags| {
                socket.recv(&mut received, flags)
            });
            assert_eq!(received.parts()[0].as_bytes(), b"active");
        }
    });
}

#[test]
#[should_panic(expected = "batch finish receive timed out")]
fn batch_finish_times_out_after_deadline_if_no_data_is_ready() {
    let ctx = Context::new().expect("context");
    let socket = ctx.create_pair_socket().expect("socket");
    let mut receiver = BatchReceiver::new(&socket, false);
    receiver.timeout_ms = 10;
    let mut received = Received::empty();
    receiver.receive(false, Some(now_ns()), |flags| {
        socket.recv(&mut received, flags)
    });
}

#[test]
#[should_panic(expected = "batch finish receive timed out")]
fn first_receive_after_deadline_is_bounded() {
    let ctx = Context::new().expect("context");
    let socket = ctx.create_pair_socket().expect("socket");
    let mut receiver = BatchReceiver::new(&socket, false);
    receiver.timeout_ms = 100;
    let mut received = Received::empty();
    let mut calls = 0;
    receiver.receive(true, Some(now_ns()), |flags| {
        calls += 1;
        if calls == 1 {
            assert_eq!(flags, RecvFlags::DONT_WAIT);
        } else {
            assert_eq!(flags, RecvFlags::NONE);
            let timeout = socket.common_options().receive_timeout().unwrap().unwrap();
            assert!(timeout <= Duration::from_millis(100));
        }
        socket.recv(&mut received, flags)
    });
}

#[test]
fn batch_finish_budget_is_not_renewed_after_a_receive() {
    let ctx = Context::new().expect("context");
    let socket = ctx.create_pair_socket().expect("socket");
    let mut receiver = BatchReceiver::new(&socket, false);
    receiver.timeout_ms = 100;
    let active_deadline = now_ns();

    receiver.receive(true, Some(active_deadline), |flags| {
        assert_eq!(flags, RecvFlags::DONT_WAIT);
        Ok(true)
    });
    std::thread::sleep(Duration::from_millis(100));
    let mut attempts = 0;
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        receiver.receive(false, Some(active_deadline), |flags| {
            assert_eq!(flags, RecvFlags::DONT_WAIT);
            attempts += 1;
            Ok(false)
        });
    }))
    .expect_err("expired receive should fail");
    assert_eq!(attempts, 1);
    assert_eq!(
        failure.downcast_ref::<&str>(),
        Some(&"batch finish receive timed out")
    );
}

#[test]
fn expired_batch_budget_still_drains_queued_first_and_remaining_messages() {
    let ctx = Context::new().expect("context");
    let socket = ctx.create_pair_socket().expect("receiver");
    let sender = ctx.create_pair_socket().expect("sender");
    let endpoint = "inproc://single-expired-receive-test";
    socket.bind(endpoint).expect("bind");
    sender.connect(endpoint).expect("connect");
    let mut receiver = BatchReceiver::new(&socket, false);
    receiver.timeout_ms = 1;
    let active_deadline = now_ns();
    for _ in 0..2 {
        sender
            .send()
            .message(Message::try_from(b"queued").expect("payload"))
            .submit_sync()
            .expect("send");
    }
    std::thread::sleep(Duration::from_millis(2));
    let mut received = Received::empty();
    for first in [true, false] {
        receiver.receive(first, Some(active_deadline), |flags| {
            assert_eq!(flags, RecvFlags::DONT_WAIT);
            socket.recv(&mut received, flags)
        });
        assert_eq!(received.parts()[0].as_bytes(), b"queued");
    }
}

#[test]
fn batch_replies_follow_completion_order() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    use std::task::Poll;
    let mut requests = ReplyTasks::new(1);
    let (tx, rx) = mpsc::channel();
    let ready = Arc::new(AtomicBool::new(false));
    for index in 0..2 {
        let tx = tx.clone();
        let ready = Arc::clone(&ready);
        let future = std::future::poll_fn(move |cx| {
            if ready.load(Ordering::Acquire) {
                Poll::Ready(Ok(vec![Message::try_from(&[index as u8][..]).unwrap()]))
            } else {
                tx.send(cx.waker().clone()).unwrap();
                Poll::Pending
            }
        });
        requests.push(Box::pin(future));
    }
    requests.poll_ready_with(|_, _| panic!("early completion"));
    let first = rx.recv().unwrap();
    let second = rx.recv().unwrap();
    ready.store(true, Ordering::Release);
    second.wake();
    first.wake();
    let mut order = Vec::new();
    requests.poll_ready_with(|_, result| order.push(result.unwrap()[0].as_bytes()[0]));
    assert_eq!(order, [1, 0]);
    assert!(!requests.any_pending());
}

#[test]
fn expired_batch_budget_still_drains_queued_core_completion() {
    let ctx = Context::new().expect("context");
    let replier = ctx.create_router_socket().expect("replier");
    let requester = ctx.create_dealer_socket().expect("requester");
    let endpoint = "inproc://single-expired-completion-test";
    replier.bind(endpoint).expect("bind");
    requester.connect(endpoint).expect("connect");
    let poller = Poller::new().expect("poller");
    poller
        .add_socket(&requester, POLLCOMPLETION, 0)
        .expect("poll request completions");
    let mut events = [PollEvent::default()];

    let submission = requester
        .request()
        .message(Message::try_from(b"request").expect("payload"))
        .submit()
        .expect("submit request");
    assert_eq!(submission.result, SubmitResult::Ok);
    let mut replies = ReplyTasks::new(1);
    replies.push(submission.reply);
    replies.poll_ready_with(|_, _| panic!("unexpected early reply"));
    let mut request = Received::empty();
    assert!(
        replier
            .recv(&mut request, RecvFlags::NONE)
            .expect("receive")
    );
    request
        .reply()
        .message(Message::try_from(b"queued").expect("payload"))
        .submit()
        .expect("submit reply");
    assert!(replies.any_pending());

    let expired_deadline = now_ns().saturating_sub(1_000_000_000);
    let mut count = 0;
    drain_replies(
        &mut replies,
        &poller,
        &mut events,
        Some(expired_deadline),
        1,
        |parts| {
            assert_eq!(parts[0].as_bytes(), b"queued");
            count += 1;
        },
    );
    assert_eq!(count, 1);
}

pub fn run_one_way(
    config: &PerfConfig,
    mut send: impl FnMut(Message),
    mut receive: impl FnMut(bool, &mut BatchMetrics<'_>),
) -> StatsResult {
    run_batches(config, |batch| {
        for _ in 0..config.batch {
            send(batch.message());
        }
        for index in 0..config.batch {
            receive(index == 0, batch);
        }
    })
}

pub fn run_reqrep(
    config: &PerfConfig,
    requester: &dyn zlink::Pollable,
    replier: &RouterSocket,
    mut submit: impl FnMut(Message) -> Result<RequestSubmission, ZlinkError>,
) -> StatsResult {
    let mut receiver = BatchReceiver::new(replier, false);
    let poller = Poller::new().expect("request completion poller");
    poller
        .add_socket(requester, POLLCOMPLETION, 0)
        .expect("poll request completions");
    let mut events = [PollEvent::default()];
    let mut requests = ReplyTasks::new(config.batch);
    run_batches(config, |batch| {
        for index in 0..config.batch {
            let submission = submit(batch.message()).expect("submit request");
            assert_eq!(
                submission.result,
                SubmitResult::Ok,
                "request admission failed at {}/{} in batch",
                index + 1,
                config.batch,
            );
            requests.push(submission.reply);
        }
        requests.poll_ready_with(|_, result| {
            result.expect("request completion");
            panic!("reply before batch replier ran");
        });
        let active_deadline = batch.active_deadline();
        for index in 0..config.batch {
            let mut request = Received::empty();
            receiver.receive(index == 0, active_deadline, |flags| {
                replier.recv(&mut request, flags)
            });
            assert!(
                request
                    .routing_id()
                    .is_some_and(|id| id.as_bytes() == SENDER_ID)
                    && request.reply_token().is_some(),
                "invalid request route"
            );
            let reply = request.reply();
            let mut parts = request.into_parts().into_iter();
            let mut reply = reply.message(parts.next().expect("request body"));
            for part in parts {
                reply = reply.message(part);
            }
            reply.submit().expect("submit reply");
        }
        drain_replies(
            &mut requests,
            &poller,
            &mut events,
            active_deadline,
            receiver.timeout_ms,
            |parts| batch.record(parts),
        );
    })
}

pub struct BatchMetrics<'a> {
    size: usize,
    part_count: usize,
    phase: u8,
    earliest_sent_at: u64,
    deadline: u64,
    stats: &'a mut LatencyStats,
    sequence: &'a mut u64,
    payload: &'a mut [u8],
}

impl BatchMetrics<'_> {
    pub fn active_deadline(&self) -> Option<u64> {
        (self.phase == PHASE_ACTIVE).then_some(self.deadline)
    }

    fn message(&mut self) -> Message {
        encode_header(
            self.payload,
            self.phase,
            self.size as u32,
            *self.sequence,
            now_ns(),
        );
        *self.sequence += 1;
        Message::try_from(&*self.payload).expect("measurement message")
    }

    pub fn record(&mut self, parts: &[Message]) {
        if self.phase == PHASE_ACTIVE {
            self.record_at(parts, now_ns());
        }
    }

    fn record_at(&mut self, parts: &[Message], completed_at: u64) {
        if completed_at >= self.deadline {
            return;
        }
        if let Some(sent_at) = active_timestamp(parts, self.size, self.part_count) {
            if (self.earliest_sent_at..=completed_at).contains(&sent_at) {
                self.stats.record_ns(completed_at - sent_at);
            }
        }
    }
}

fn run_batches(
    config: &PerfConfig,
    mut run_batch: impl FnMut(&mut BatchMetrics<'_>),
) -> StatsResult {
    let mut stats = LatencyStats::new();
    let mut sequence = 1;
    let mut payload = vec![b'a'; config.size];
    let warmup_ms = SINGLE_WARMUP_MS
        .trim()
        .parse()
        .expect("single warmup milliseconds");
    for (phase, duration) in [
        (PHASE_WARMUP, Duration::from_millis(warmup_ms)),
        (PHASE_ACTIVE, Duration::from_secs(config.duration_seconds)),
    ] {
        let start = now_ns();
        let deadline = start.saturating_add(duration.as_nanos().min(u64::MAX as u128) as u64);
        let mut batch = BatchMetrics {
            size: config.size,
            part_count: config.part_count,
            phase,
            earliest_sent_at: match config.batch_kind {
                BatchKind::OneWay => 0,
                BatchKind::RequestReply => start,
            },
            deadline,
            stats: &mut stats,
            sequence: &mut sequence,
            payload: &mut payload,
        };
        while now_ns() < deadline {
            run_batch(&mut batch);
        }
    }
    assert!(
        stats.count > 0,
        "no valid measurements during the active phase"
    );
    stats.finish()
}

#[test]
#[should_panic(expected = "no valid measurements during the active phase")]
fn one_way_fails_without_valid_active_measurements() {
    let config = PerfConfig {
        transport: "inproc".into(),
        size: 64,
        duration_seconds: 1,
        batch: 1,
        part_count: 2,
        batch_kind: BatchKind::OneWay,
    };
    run_one_way(&config, drop, |_, metrics| metrics.record(&[]));
}

pub fn print_result(pattern: &str, config: &PerfConfig, stats: StatsResult) {
    let key = format!(
        "RESULT,current,{pattern},{},{}",
        config.transport, config.size
    );
    let throughput = stats.count as f64 / config.duration_seconds as f64;
    let bandwidth = throughput * config.size as f64 / 1_000_000.0;
    println!("{key},throughput,{throughput:.3}");
    println!("{key},bandwidth,{bandwidth:.3}");
    println!("{key},latency,{:.6}", stats.mean_ns / 1_000_000.0);
    println!("{key},latency_p95,{:.6}", stats.p95_ns / 1_000_000.0);
    println!("{key},latency_p99,{:.6}", stats.p99_ns / 1_000_000.0);
}

#[test]
fn reqrep_completion_counts_only_before_active_deadline() {
    let mut stats = LatencyStats::with_sample_cap(0);
    let mut sequence = 1;
    let mut batch = BatchMetrics {
        size: 64,
        part_count: 2,
        phase: PHASE_ACTIVE,
        earliest_sent_at: 100,
        deadline: 200,
        stats: &mut stats,
        sequence: &mut sequence,
        payload: &mut [0; 64],
    };
    encode_header(batch.payload, PHASE_ACTIVE, 64, 1, 100);
    let mut parts = vec![Message::try_from(&*batch.payload).expect("measurement message")];
    parts.push(Message::new().expect("empty measurement tail"));
    batch.phase = PHASE_WARMUP;
    batch.deadline = u64::MAX;
    batch.record(&parts);
    batch.phase = PHASE_ACTIVE;
    batch.deadline = 200;
    batch.record_at(&[], 150);
    parts[1] = Message::try_from(&b"x"[..]).expect("non-empty tail");
    batch.record_at(&parts, 150);
    parts[1] = Message::new().expect("empty measurement tail");
    parts.push(Message::new().expect("extra part"));
    batch.record_at(&parts, 150);
    parts.pop();
    let valid_payload = parts.remove(0);
    for (offset, bad_byte) in [(0, 0), (4, 2), (8, PHASE_WARMUP), (9, 63)] {
        let mut invalid = Message::try_from(valid_payload.as_bytes()).expect("invalid fixture");
        invalid.data_mut()[offset] = bad_byte;
        parts.insert(0, invalid);
        batch.record_at(&parts, 150);
        parts.remove(0);
    }
    parts.insert(
        0,
        Message::try_from(&valid_payload.as_bytes()[..63]).expect("wrong length"),
    );
    batch.record_at(&parts, 150);
    parts[0] = valid_payload;
    for completed_at in [200, 201, 199] {
        batch.record_at(&parts, completed_at);
    }
    let result = stats.finish();
    assert_eq!(result.count, 1);
    assert_eq!(result.mean_ns, 99.0);
}

#[test]
fn one_way_active_window_uses_receive_time() {
    let mut stats = LatencyStats::with_sample_cap(0);
    let mut sequence = 1;
    let mut payload = [0; 64];
    encode_header(&mut payload, PHASE_ACTIVE, 64, 27, 99);
    let mut batch = BatchMetrics {
        size: payload.len(),
        part_count: 1,
        phase: PHASE_ACTIVE,
        earliest_sent_at: 0,
        deadline: 200,
        stats: &mut stats,
        sequence: &mut sequence,
        payload: &mut payload,
    };
    let parts = [Message::try_from(&*batch.payload).expect("measurement message")];
    batch.record_at(&parts, 100);
    batch.record_at(&parts, 200);
    let result = stats.finish();
    assert_eq!(result.count, 1);
    assert_eq!(result.mean_ns, 1.0);
}

// -- Latency statistics ------------------------------------------------------

struct LatencyStats {
    samples: Vec<u64>,
    count: u64,
    sum: u64,
    sample_cap: usize,
    seen: u64,
    rng: u32,
}

impl LatencyStats {
    fn new() -> Self {
        Self::with_sample_cap(resolve_single_latency_sample_cap())
    }

    fn with_sample_cap(sample_cap: usize) -> Self {
        Self {
            samples: Vec::with_capacity(sample_cap),
            count: 0,
            sum: 0,
            sample_cap,
            seen: 0,
            rng: 0xA341316C,
        }
    }

    // The exact count and sum cover every sample. Percentiles use a bounded
    // reservoir so long runs do not grow memory without bound.
    fn record_ns(&mut self, latency_ns: u64) {
        self.count += 1;
        self.sum += latency_ns;
        self.seen += 1;
        if self.sample_cap == 0 {
            return;
        }
        if self.samples.len() < self.sample_cap {
            self.samples.push(latency_ns);
            return;
        }
        self.rng = self.rng.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let slot = u64::from(self.rng) % self.seen;
        if slot < self.sample_cap as u64 {
            self.samples[slot as usize] = latency_ns;
        }
    }

    fn finish(&mut self) -> StatsResult {
        if self.count == 0 {
            return StatsResult::default();
        }
        let mean = self.sum as f64 / self.count as f64;
        let (p95, p99) = if self.samples.is_empty() {
            (mean, mean)
        } else {
            self.samples.sort_unstable();
            (
                percentile(&self.samples, 0.95),
                percentile(&self.samples, 0.99),
            )
        };
        StatsResult {
            count: self.count,
            mean_ns: mean,
            p95_ns: p95,
            p99_ns: p99,
        }
    }
}

fn resolve_single_latency_sample_cap() -> usize {
    std::env::var("PERF_SINGLE_LATENCY_SAMPLE_CAP")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .unwrap_or(1_000_000)
}

#[cfg(test)]
mod latency_stats_tests {
    use super::LatencyStats;

    #[test]
    fn zero_cap_keeps_exact_mean_without_reservoir_samples() {
        let mut stats = LatencyStats::with_sample_cap(0);
        stats.record_ns(100);
        stats.record_ns(300);

        assert!(stats.samples.is_empty());
        let result = stats.finish();
        assert_eq!(result.count, 2);
        assert_eq!(result.mean_ns, 200.0);
        assert_eq!(result.p95_ns, 200.0);
        assert_eq!(result.p99_ns, 200.0);
    }

    #[test]
    fn reservoir_is_bounded_while_count_and_mean_remain_exact() {
        let mut stats = LatencyStats::with_sample_cap(2);
        for latency in 1..=10 {
            stats.record_ns(latency);
        }

        assert_eq!(stats.samples.len(), 2);
        let result = stats.finish();
        assert_eq!(result.count, 10);
        assert_eq!(result.mean_ns, 5.5);
    }
}

// C perf_single_latency.hpp percentile_from_sorted(): linear interpolation
// between adjacent sorted samples (exact percentile, not nearest-rank).
fn percentile(sorted: &[u64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if q <= 0.0 {
        return sorted[0] as f64;
    }
    if q >= 1.0 {
        return sorted[sorted.len() - 1] as f64;
    }
    let pos = (sorted.len() - 1) as f64 * q;
    let lo = pos as usize;
    let hi = if lo + 1 < sorted.len() { lo + 1 } else { lo };
    let frac = pos - lo as f64;
    sorted[lo] as f64 + (sorted[hi] as f64 - sorted[lo] as f64) * frac
}

#[derive(Default)]
pub struct StatsResult {
    count: u64,
    mean_ns: f64,
    p95_ns: f64,
    p99_ns: f64,
}

#[derive(Clone, Copy)]
pub enum BatchKind {
    OneWay,
    RequestReply,
}

impl BatchKind {
    fn size(self, msg_size: usize, override_batch: Option<&str>) -> usize {
        let default = match self {
            Self::OneWay => (SINGLE_BATCH_BYTE_BUDGET / msg_size).clamp(1, SINGLE_BATCH_MAX),
            Self::RequestReply => SINGLE_REQREP_BATCH
                .iter()
                .find_map(|&(size, batch)| (size == msg_size).then_some(batch))
                .unwrap_or_else(|| panic!("no REQREP batch size (N_rr) for {msg_size} B")),
        };
        let batch = override_batch.map_or(default, |value| {
            value.parse::<usize>().expect("positive batch size")
        });
        assert!(batch > 0, "batch must be positive");
        batch
    }
}

pub struct PerfConfig {
    transport: String,
    size: usize,
    duration_seconds: u64,
    batch: usize,
    pub part_count: usize,
    batch_kind: BatchKind,
}

impl PerfConfig {
    pub fn from_env_and_args(batch_kind: BatchKind) -> Self {
        let args: Vec<String> = std::env::args().collect();
        let mut size = 64;
        let mut duration = env_or_u64("PERF_SINGLE_DURATION_SECONDS", 5);
        let mut batch = std::env::var("PERF_SINGLE_BATCH").ok();
        let mut transport = "inproc".to_string();
        let mut i = 1;

        if args.len() >= 4
            && !args[1].starts_with('-')
            && !args[2].starts_with('-')
            && !args[3].starts_with('-')
        {
            transport = args[2].clone();
            size = args[3].parse().unwrap();
            i = 4;
        }

        while i < args.len() {
            match args[i].as_str() {
                "--msg-size" if i + 1 < args.len() => {
                    size = args[i + 1].parse().unwrap();
                    i += 2;
                }
                "--batch" if i + 1 < args.len() => {
                    batch = Some(args[i + 1].clone());
                    i += 2;
                }
                "--duration" if i + 1 < args.len() => {
                    duration = args[i + 1].parse().unwrap();
                    i += 2;
                }
                "--transport" if i + 1 < args.len() => {
                    transport = args[i + 1].clone();
                    i += 2;
                }
                "--pattern" if i + 1 < args.len() => {
                    i += 2;
                }
                _ => {
                    i += 1;
                }
            }
        }

        assert!(
            size >= HEADER_SIZE,
            "msg-size must be >= {HEADER_SIZE}, got {size}"
        );

        assert!(
            u32::try_from(size).is_ok(),
            "msg-size exceeds the metric header"
        );
        assert!(duration > 0, "duration must be positive");
        Self {
            batch: batch_kind.size(size, batch.as_deref()),
            batch_kind,
            part_count: if std::env::var("PERF_PART_COUNT").as_deref() == Ok("1") {
                1
            } else {
                2
            },
            transport,
            size,
            duration_seconds: duration,
        }
    }
}

#[test]
fn request_reply_uses_policy_batch_sizes() {
    for (size, expected) in [
        (64, 1024),
        (256, 1024),
        (1024, 1024),
        (4096, 466),
        (16384, 7),
        (65536, 1),
    ] {
        assert_eq!(BatchKind::RequestReply.size(size, None), expected);
        assert_eq!(BatchKind::RequestReply.size(size, Some("1025")), 1025);
    }
    assert_eq!(BatchKind::OneWay.size(4096, None), 1024);
    assert_eq!(BatchKind::OneWay.size(16384, None), 256);
    assert_eq!(BatchKind::OneWay.size(65536, None), 64);
}

#[test]
#[should_panic(expected = "no REQREP batch size (N_rr) for 2048 B")]
fn request_reply_rejects_sizes_outside_policy_table() {
    BatchKind::RequestReply.size(2048, Some("3"));
}

fn socket_timeout_ms(name: &str, fallback: Option<u64>) -> u64 {
    let raw = std::env::var(name).unwrap_or_default();
    let value = if raw.is_empty() {
        if let Some(timeout_ms) = fallback {
            return timeout_ms;
        }
        SINGLE_SOCKET_TIMEOUT_MS.trim()
    } else {
        &raw
    };
    value
        .parse::<u64>()
        .ok()
        .filter(|&timeout| timeout > 0)
        .unwrap_or_else(|| panic!("{name} must be a positive integer in milliseconds"))
}

fn env_or_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn reserve_tcp_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve tcp port");
    listener.local_addr().expect("tcp addr").port()
}

fn endpoint(transport: &str, suffix: &str) -> Option<String> {
    match transport {
        "inproc" => Some(format!("inproc://perf-{suffix}")),
        "ipc" => Some(format!(
            "ipc:///tmp/zlink-rust-perf-{suffix}-{}-{}.ipc",
            std::process::id(),
            now_ns()
        )),
        "ws" => Some(format!("ws://127.0.0.1:{}", reserve_tcp_port())),
        "wss" => Some(format!("wss://127.0.0.1:{}", reserve_tcp_port())),
        "tls" => Some(format!("tls://127.0.0.1:{}", reserve_tcp_port())),
        "tcp" => Some(format!("tcp://127.0.0.1:{}", reserve_tcp_port())),
        _ => None,
    }
}
