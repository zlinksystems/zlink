//! Shared setup, batch progression, and metrics for single socket benchmarks.
use std::path::Path;
use std::sync::OnceLock;
use std::task::{Context as TaskContext, Poll, Waker};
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

fn encode_header(buf: &mut [u8], phase: u8, msg_size: u32, seq: u64, sent_at: u64) {
    buf[0..4].copy_from_slice(&MAGIC.to_le_bytes());
    buf[4..8].copy_from_slice(&BENCHMARK_RUN_ID.to_le_bytes());
    buf[8] = phase;
    buf[9..13].copy_from_slice(&msg_size.to_le_bytes());
    buf[13..21].copy_from_slice(&seq.to_le_bytes());
    buf[21..29].copy_from_slice(&(sent_at as i64).to_le_bytes());
}

fn active_timestamp(parts: &[Message], expected_size: usize) -> Option<u64> {
    let expected_parts = measurement_part_count();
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
macro_rules! perf_terminal {
    ($operation:expr, $payload:expr, $terminal:ident) => {{
        let operation = $operation.message($payload);
        if $crate::measurement_part_count() == 2 {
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
    configure_socket(&binder.options(), publish, allow_manual);
    configure_socket(&connector.options(), publish, allow_manual);
    if matches!(config.transport.as_str(), "tls" | "wss") {
        let tls = resolve_perf_tls_paths().expect("TLS certs not found");
        setup_raw_tls_server(binder, &tls).expect("binder TLS");
        setup_raw_tls_client(connector, &tls).expect("connector TLS");
    }

    let mut binder_monitor = open_ready_monitor(binder);
    let mut connector_monitor = open_ready_monitor(connector);
    binder.bind_endpoint(&endpoint).expect("bind");
    connector
        .connect_endpoint(&binder.resolved_endpoint().unwrap_or(endpoint))
        .expect("connect");

    wait_monitor_ready(&binder_monitor, binder, routing_activity, "binder");
    wait_monitor_ready(&connector_monitor, connector, routing_activity, "connector");
    binder_monitor.close().expect("close binder monitor");
    connector_monitor.close().expect("close connector monitor");

    if publish {
        let settle = env_or_u64("PERF_SINGLE_PUBSUB_READY_SETTLE_MS", 1000);
        std::thread::sleep(Duration::from_millis(settle));
    }
    let report_options = std::env::var_os("PERF_SINGLE_REPORT_SOCKET_OPTIONS").is_some();
    for (role, options) in [("bind", binder.options()), ("connect", connector.options())] {
        let (sndhwm, rcvhwm) = read_hwm(&options, role, allow_manual);
        if report_options {
            eprintln!(
                "SOCKET_OPTIONS,{pattern},{},{},{role},{sndhwm},{rcvhwm},{}={}",
                config.transport,
                config.size,
                config.batch_kind.label(),
                config.batch,
            );
        }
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
    let timeout = env_or_u64("PERF_CONNECT_READY_TIMEOUT_MS", 1000);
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

fn configure_socket(options: &zlink::CommonSocketOptions<'_>, publish: bool, allow_manual: bool) {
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
        .set_send_timeout(Some(Duration::from_millis(env_or_u64(
            "PERF_SINGLE_SNDTIMEO_MS",
            200,
        ))))
        .expect("set send timeout");
    let receive_timeout = receive_timeout();
    let receive_timeout = if publish {
        Duration::from_millis(env_or_u64(
            "PERF_SINGLE_PUBSUB_RCVTIMEO_MS",
            receive_timeout.as_millis() as u64,
        ))
    } else {
        receive_timeout
    };
    options
        .set_receive_timeout(Some(receive_timeout))
        .expect("set receive timeout");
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
#[should_panic(expected = "bind SNDHWM/RCVHWM readback")]
fn nonzero_hwm_requires_manual_override() {
    let ctx = Context::new().expect("context");
    let socket = ctx.create_pair_socket().expect("socket");
    let options = socket.options();
    options.set_send_high_water_mark(7).expect("set SNDHWM");
    options.set_receive_high_water_mark(0).expect("set RCVHWM");
    assert_eq!(read_hwm(&options, "bind", true), (7, 0));
    read_hwm(&options, "bind", false);
}

pub fn receive_timeout() -> Duration {
    Duration::from_millis(env_or_u64("PERF_SINGLE_RCVTIMEO_MS", 200))
}

pub fn pubsub_no_drop() -> bool {
    env_or_u64("PERF_SINGLE_PUBSUB_XPUB_NODROP", 1) != 0
}

pub fn check_route(
    send: impl FnOnce(Message),
    receiver: &RouterSocket,
    receive_reply: impl FnOnce(&mut Received, RecvFlags) -> Result<bool, zlink::RecvError>,
) {
    send(Message::try_from(b"PING").expect("routing check ping"));
    let mut message = Received::empty();
    assert!(
        receiver
            .recv(&mut message, RecvFlags::NONE)
            .expect("routing check receive")
    );
    assert_eq!(message.parts()[0].as_bytes(), b"PING");
    message
        .send()
        .message(Message::try_from(b"PONG").expect("routing check pong"))
        .submit_sync()
        .expect("routing check reply");
    assert!(receive_reply(&mut message, RecvFlags::NONE).expect("routing check receive reply"));
    assert_eq!(message.parts()[0].as_bytes(), b"PONG");
}

pub fn receive_in_batch(
    first: bool,
    mut receive: impl FnMut(RecvFlags) -> Result<bool, zlink::RecvError>,
) {
    if !first && receive(RecvFlags::DONT_WAIT).expect("drain batch") {
        return;
    }
    // A transport can deliver a batch in several readable bursts.
    assert!(
        receive(RecvFlags::NONE).expect("receive batch"),
        "batch receive timed out"
    );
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
    let timeout = receive_timeout();
    let poller = Poller::new().expect("request completion poller");
    poller
        .add_socket(requester, POLLCOMPLETION, 0)
        .expect("poll request completions");
    let mut events = [PollEvent::default()];
    let mut task_context = TaskContext::from_waker(Waker::noop());
    let mut requests = Vec::with_capacity(config.batch);
    let mut request = Received::empty();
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
        for index in 0..config.batch {
            receive_in_batch(index == 0, |flags| replier.recv(&mut request, flags));
            let reply = request.reply();
            let mut parts = std::mem::take(&mut request).into_parts().into_iter();
            // Keep completion progression for malformed requests, including an empty envelope.
            let first = parts
                .next()
                .unwrap_or_else(|| Message::new().expect("empty reply"));
            let mut reply = reply.message(first);
            for part in parts {
                reply = reply.message(part);
            }
            reply.submit().expect("submit reply");
        }
        for mut reply in requests.drain(..) {
            let parts = loop {
                match reply.as_mut().poll(&mut task_context) {
                    Poll::Ready(outcome) => break outcome.expect("request completion"),
                    Poll::Pending => {
                        let ready = poller
                            .wait(&mut events, timeout.as_millis() as i64)
                            .expect("wait for request completion");
                        assert!(ready > 0, "request completion poll timed out");
                    }
                }
            };
            batch.record(&parts);
        }
    })
}

pub struct BatchMetrics<'a> {
    size: usize,
    phase: u8,
    start: u64,
    deadline: u64,
    stats: &'a mut LatencyStats,
    sequence: &'a mut u64,
    payload: &'a mut [u8],
}

impl BatchMetrics<'_> {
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
        self.record_at(parts, now_ns());
    }

    fn record_at(&mut self, parts: &[Message], completed_at: u64) {
        if self.phase != PHASE_ACTIVE || completed_at >= self.deadline {
            return;
        }
        if let Some(sent_at) = active_timestamp(parts, self.size) {
            if (self.start..=completed_at).contains(&sent_at) {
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
    let mut payload = vec![0; config.size];
    for (phase, duration) in [
        (PHASE_WARMUP, Duration::from_millis(1000)),
        (PHASE_ACTIVE, Duration::from_secs(config.duration_seconds)),
    ] {
        let start = now_ns();
        let deadline = start.saturating_add(duration.as_nanos().min(u64::MAX as u128) as u64);
        let mut batch = BatchMetrics {
            size: config.size,
            phase,
            start,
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
        phase: PHASE_ACTIVE,
        start: 100,
        deadline: 200,
        stats: &mut stats,
        sequence: &mut sequence,
        payload: &mut [0; 64],
    };
    encode_header(batch.payload, PHASE_ACTIVE, 64, 1, 100);
    let mut parts = vec![Message::try_from(&*batch.payload).expect("measurement message")];
    if measurement_part_count() == 2 {
        parts.push(Message::new().expect("empty measurement tail"));
    }
    batch.phase = PHASE_WARMUP;
    batch.record_at(&parts, 150);
    batch.phase = PHASE_ACTIVE;
    batch.record_at(&[], 150);
    if measurement_part_count() == 2 {
        parts[1] = Message::try_from(&b"x"[..]).expect("non-empty tail");
        batch.record_at(&parts, 150);
        parts[1] = Message::new().expect("empty measurement tail");
    }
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
    fn label(self) -> &'static str {
        match self {
            Self::OneWay => "N",
            Self::RequestReply => "N_rr",
        }
    }

    fn size(self, msg_size: usize, override_batch: Option<&str>) -> usize {
        let default = match self {
            Self::OneWay => (4 * 1024 * 1024 / msg_size).clamp(1, 1024),
            // PERF_SINGLE_TEST_POLICY.md §1.1.3 request-reply table (PR #6743).
            Self::RequestReply => match msg_size {
                64 | 256 | 1024 => 1024,
                4096 => 466,
                16384 => 7,
                65536 => 1,
                _ => panic!("no REQREP batch size (N_rr) for {msg_size} B"),
            },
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
        assert_eq!(BatchKind::RequestReply.size(size, Some("3")), 3);
    }
    assert_eq!(BatchKind::OneWay.size(4096, None), 1024);
    assert_eq!(BatchKind::OneWay.size(16384, None), 256);
    assert_eq!(BatchKind::OneWay.size(65536, None), 64);
}

#[test]
#[should_panic(expected = "no REQREP batch size (N_rr) for 2048 B")]
fn request_reply_rejects_sizes_outside_policy_table() {
    BatchKind::RequestReply.size(2048, None);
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
