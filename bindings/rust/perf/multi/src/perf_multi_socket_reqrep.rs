//! Shared multi-socket request/reply benchmark implementation.

use crate::common;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::{self, BufRead, Write};
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::{Duration, Instant};
use zlink::{
    DealerSocket, Message, POLLCOMPLETION, POLLIN, POLLOUT, PollEvent, Poller, RecvFlags,
    RecvResult, RequestSubmission, RouterSocket, RoutingId, SubmitError, SubmitResult, ZlinkError,
};

const SERVER_ROUTING_ID: &[u8] = b"SERVER";

#[derive(Clone, Copy)]
pub struct ReqRepConfig {
    pattern: &'static str,
    router_clients: bool,
    server_has_routing_id: bool,
}

impl ReqRepConfig {
    pub const fn dealer_router() -> Self {
        Self {
            pattern: "DEALER_ROUTER_REQREP",
            router_clients: false,
            server_has_routing_id: false,
        }
    }

    pub const fn router_router() -> Self {
        Self {
            pattern: "ROUTER_ROUTER_REQREP",
            router_clients: true,
            server_has_routing_id: true,
        }
    }
}

enum RequestClientSocket {
    Dealer(DealerSocket),
    Router {
        socket: RouterSocket,
        target: RoutingId,
    },
}

type AdmissionTask = Pin<Box<dyn Future<Output = Result<(), SubmitError>> + Send>>;

impl RequestClientSocket {
    fn submit_request(
        &self,
        payload: Message,
        timeout: Duration,
    ) -> Result<RequestSubmission, ZlinkError> {
        let operation = match self {
            Self::Dealer(socket) => socket.request(),
            Self::Router { socket, target } => socket.request(target),
        }
        .message(payload);
        if common::measurement_part_count() == 2 {
            operation
                .message(Message::try_from(&[] as &[u8]).expect("empty request tail"))
                .timeout(timeout)
                .submit()
        } else {
            operation.timeout(timeout).submit()
        }
    }
}

pub fn run_server(config: ReqRepConfig) {
    let args = common::MultiArgs::parse();
    let settings = common::MultiSettings::from_env();
    let ctx = common::perf_server_context();
    let router = ctx.create_router_socket().expect("router");
    if config.server_has_routing_id {
        router
            .set_routing_id(&RoutingId::from(SERVER_ROUTING_ID))
            .expect("set server routing id");
    }
    common::apply_multi_hwm(&router, &settings);
    router
        .common_options()
        .set_send_timeout(common::timeout_ms(settings.send_timeout_ms))
        .expect("send timeout");
    router
        .common_options()
        .set_receive_timeout(common::timeout_ms(settings.receive_timeout_ms))
        .expect("recv timeout");
    if matches!(args.transport.as_str(), "tls" | "wss") {
        let tls = common::resolve_perf_tls_paths().expect("TLS certs not found");
        common::setup_raw_tls_server(&router, &tls).expect("server tls");
    }

    let Some(bind_endpoint) = common::resolve_server_bind_endpoint(config.pattern, &args.transport)
    else {
        return;
    };
    if let Err(error) = router.bind(&bind_endpoint) {
        if common::handle_transport_setup_error(config.pattern, &args.transport, "bind", error) {
            return;
        }
        panic!("bind: {error}");
    }
    ctx.recalculate_auto_hwm().expect("recalculate auto hwm");
    common::print_ready(&router.last_endpoint().expect("endpoint"));

    let stop = Arc::new(AtomicBool::new(false));
    let stop_reader = Arc::clone(&stop);
    thread::spawn(move || {
        let stdin = io::stdin();
        for line in stdin.lock().lines() {
            match line {
                Ok(line) if matches!(line.trim(), "STOP" | "QUIT") => break,
                Ok(_) => {}
                Err(_) => break,
            }
        }
        stop_reader.store(true, Ordering::Release);
    });

    serve_requests(&router, &stop, |request| reply_request(request, &stop));
}

pub(crate) fn serve_requests(
    router: &RouterSocket,
    stop: &AtomicBool,
    mut reply: impl FnMut(&zlink::Received) -> bool,
) {
    let poller = Poller::new().expect("poller");
    poller.add_socket(router, POLLIN, 0).expect("poller add");
    let mut events = [PollEvent::default()];
    let mut pending = VecDeque::new();
    let mut request = zlink::Received::empty();
    let mut by_route = HashMap::<RoutingId, usize>::new();
    let mut interest = POLLIN;
    let mut deadline = None;
    loop {
        let stopping = stop.load(Ordering::Acquire);
        if stopping && pending.is_empty() {
            break;
        }
        let wait = if stopping {
            let end = *deadline.get_or_insert_with(|| Instant::now() + Duration::from_secs(10));
            assert!(Instant::now() < end, "reply drain timed out");
            common::poll_timeout_until(end).min(100)
        } else {
            100
        };
        let wanted =
            if stopping { 0 } else { POLLIN } | if pending.is_empty() { 0 } else { POLLOUT };
        if wanted != interest {
            poller
                .modify_socket(router, wanted)
                .expect("reply interest");
            interest = wanted;
        }
        if poller.wait(&mut events, wait).expect("reply poll") == 0 {
            continue;
        }
        if events[0].revents & POLLIN != 0 {
            while !stop.load(Ordering::Acquire) {
                match router.recv(&mut request, RecvFlags::DONT_WAIT) {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) if error.code() == RecvResult::NoData => break,
                    Err(error) => panic!("request receive failed: {error}"),
                }
                let route = *request.routing_id().expect("request route");
                assert!(
                    !route.is_empty()
                        && request.reply_token().is_some()
                        && !common::message_payload(request.parts()).is_empty(),
                    "invalid request"
                );
                if !by_route.is_empty() && by_route.contains_key(&route) || !reply(&request) {
                    *by_route.entry(route).or_default() += 1;
                    pending.push_back(std::mem::take(&mut request));
                }
            }
        }
        if events[0].revents & POLLOUT != 0 {
            let request = pending.pop_front().expect("pending reply");
            if reply(&request) {
                let route = request.routing_id().expect("request route");
                let remaining = by_route.get_mut(route).expect("pending route");
                *remaining -= 1;
                if *remaining == 0 {
                    by_route.remove(route);
                }
            } else {
                pending.push_back(request);
            }
        }
    }
}

fn reply_request(request: &zlink::Received, stop: &AtomicBool) -> bool {
    // submit consumes the attempt, including on backpressure.
    let mut parts = request
        .parts()
        .iter()
        .map(|part| part.try_clone().expect("share reply part"));
    let mut reply = request.reply().message(parts.next().expect("request body"));
    for part in parts {
        reply = reply.message(part);
    }
    match reply.submit() {
        Ok(()) => true,
        Err(error)
            if error.code() == SubmitResult::Backpressured
                && error.internal_errno() == libc::EAGAIN =>
        {
            false
        }
        Err(error)
            if stop.load(Ordering::Acquire)
                && matches!(error.internal_errno(), libc::ENOTCONN | 0) =>
        {
            true
        }
        Err(error) => panic!("request reply failed: {error}"),
    }
}

pub fn run_client(config: ReqRepConfig) {
    let args = common::MultiArgs::parse();
    let settings = common::MultiSettings::from_env();
    let ctx = common::perf_client_context();
    let server_routing_id = RoutingId::from(SERVER_ROUTING_ID);
    let mut sockets = Vec::with_capacity(settings.clients);
    let mut monitors = Vec::with_capacity(settings.clients);

    for index in 0..settings.clients {
        let routing_id = RoutingId::from(format!("client_{index}").as_bytes());
        if config.router_clients {
            let socket = ctx.create_router_socket().expect("router client");
            common::apply_multi_hwm(&socket, &settings);
            configure_client_options(&socket, &settings);
            socket
                .set_routing_id(&routing_id)
                .expect("set client routing id");
            socket
                .router_options()
                .set_connect_routing_id(&server_routing_id)
                .expect("set connect routing id");
            if matches!(args.transport.as_str(), "tls" | "wss") {
                let tls = common::resolve_perf_tls_paths().expect("TLS certs not found");
                common::setup_raw_tls_client(&socket, &tls).expect("client tls");
            }
            let monitor = common::open_connection_ready_monitor(&socket);
            socket.connect(&args.endpoint).expect("connect");
            sockets.push(RequestClientSocket::Router {
                socket,
                target: server_routing_id,
            });
            monitors.push(monitor);
        } else {
            let socket = ctx.create_dealer_socket().expect("dealer client");
            common::apply_multi_hwm(&socket, &settings);
            configure_client_options(&socket, &settings);
            socket
                .set_routing_id(&routing_id)
                .expect("set client routing id");
            if matches!(args.transport.as_str(), "tls" | "wss") {
                let tls = common::resolve_perf_tls_paths().expect("TLS certs not found");
                common::setup_raw_tls_client(&socket, &tls).expect("client tls");
            }
            let monitor = common::open_connection_ready_monitor(&socket);
            socket.connect(&args.endpoint).expect("connect");
            sockets.push(RequestClientSocket::Dealer(socket));
            monitors.push(monitor);
        }
    }

    common::wait_monitors_ready(&mut monitors, 1, "multi request client");
    ctx.recalculate_auto_hwm().expect("recalculate auto hwm");

    let completion_poller = Poller::new().expect("request completion poller");
    for (slot, socket) in sockets.iter().enumerate() {
        match socket {
            RequestClientSocket::Dealer(socket) => completion_poller
                .add_socket(socket, POLLCOMPLETION, slot)
                .expect("request completion poller add"),
            RequestClientSocket::Router { socket, .. } => completion_poller
                .add_socket(socket, POLLCOMPLETION, slot)
                .expect("request completion poller add"),
        }
    }
    let result = measure_requests(
        config,
        args.msg_size,
        settings.duration_seconds,
        common::resolve_multi_reqrep_timeout(),
        sockets.len(),
        &completion_poller,
        |slot, message, timeout| sockets[slot].submit_request(message, timeout),
    );
    if let Some(socket) = sockets.first() {
        match socket {
            RequestClientSocket::Dealer(socket) => common::print_multi_auto_hwm_detail(
                socket,
                "endpoint",
                &args.transport,
                args.msg_size,
                "dealer",
            ),
            RequestClientSocket::Router { socket, .. } => common::print_multi_auto_hwm_detail(
                socket,
                "endpoint",
                &args.transport,
                args.msg_size,
                "router",
            ),
        }
    }

    common::print_result(
        config.pattern,
        &args.transport,
        args.msg_size,
        settings.duration_seconds,
        &result,
    );
    // PERF_MULTI_TEST_POLICY.md:379,386-388 / PERF_POLICY.md:483-486 - emit
    // CLIENT_DONE, keep the request completion target sockets open, and close
    // them only after the runner has stopped the server and sent STOP.
    // C reference: bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:792,:722-731.
    println!("CLIENT_DONE,{}", args.msg_size);
    io::stdout().flush().ok();
    if !wait_for_runner_stop_after_done() {
        panic!("runner closed stdin before STOP after CLIENT_DONE");
    }
}

fn measure_requests(
    config: ReqRepConfig,
    message_size: usize,
    active_seconds: u64,
    paced_timeout: Duration,
    slots: usize,
    completion_poller: &Poller,
    mut submit: impl FnMut(usize, Message, Duration) -> Result<RequestSubmission, ZlinkError>,
) -> common::StatsResult {
    let mut completion_events = vec![PollEvent::default(); slots.max(1)];
    let payload_size = message_size.max(common::HEADER_SIZE);
    let latency_seconds = common::latency_seconds(active_seconds);
    let mut active_received = 0;
    let mut active_sends = 0;
    let mut schedule = None;
    let mut payload = vec![0u8; payload_size];
    loop {
        let paced = active_received > 0;
        let request_timeout = if paced {
            paced_timeout
        } else {
            common::PHASE_DRAIN_LIMIT
        };
        let duration = if paced {
            common::SETTLE_NS + latency_seconds * common::SECOND_NS
        } else {
            active_seconds * common::SECOND_NS
        };
        let end = common::now_ns() + duration;
        if paced {
            schedule = Some(common::Schedule::new(
                end - common::SETTLE_NS - latency_seconds * common::SECOND_NS,
                active_received,
                active_seconds,
            ));
        }
        let mut sender = 0;
        let mut sequences = vec![1u64; slots];
        let mut requests = common::ConcurrentTasks::new(slots);
        let mut admissions = common::ConcurrentTasks::<AdmissionTask>::new(slots);
        let mut latency = common::LatencyStats::new();
        let mut paced_received = 0;
        let sample_start = schedule.as_ref().map(|s| s.epoch + common::SETTLE_NS);
        let mut complete_reply = |completion| {
            paced_received +=
                process_completion(completion, message_size, end, sample_start, &mut latency);
        };

        // Submit once per socket per turn, then progress both admission and reply
        // completions. This preserves continuous load without starving the poller.
        let submit_end = common::now_ns() + duration;
        while common::now_ns() < submit_end {
            let mut progressed = false;
            for _ in 0..slots {
                let now = common::now_ns();
                if now >= submit_end || schedule.as_ref().is_some_and(|schedule| !schedule.due(now))
                {
                    break;
                }
                let socket_index = sender;
                sender = (sender + 1) % slots;
                if admissions.is_pending(socket_index) {
                    continue;
                }
                let sequence = sequences[socket_index];
                sequences[socket_index] = sequence.wrapping_add(1);
                common::encode_header(
                    &mut payload,
                    if paced {
                        common::PHASE_LATENCY
                    } else {
                        common::PHASE_ACTIVE
                    },
                    message_size as u32,
                    sequence,
                );
                let message = Message::try_from(payload.as_slice()).expect("request payload");
                let submission = submit(socket_index, message, request_timeout)
                    .unwrap_or_else(|error| panic!("request submit failed: {error}"));
                let result = submission.result;
                progressed |= result == SubmitResult::Ok;
                if result == SubmitResult::Backpressured {
                    admissions.insert(socket_index, submission.admitted);
                } else if let Some(schedule) = &mut schedule {
                    schedule.admit(common::now_ns());
                } else if common::now_ns() < end {
                    active_sends += 1;
                }
                requests.push(submission.reply);
            }

            if admissions.any_pending() && schedule.as_ref().is_none_or(|s| s.due(common::now_ns()))
            {
                admissions.poll_ready_while(|_, result| {
                    result.unwrap_or_else(|error| panic!("request admission failed: {error}"));
                    let now = common::now_ns();
                    if let Some(schedule) = &mut schedule {
                        schedule.admit(now);
                    } else if now < end {
                        active_sends += 1;
                    }
                    progressed = true;
                    schedule.as_ref().is_none_or(|s| s.due(common::now_ns()))
                });
            }
            requests.poll_ready_with(|_, reply| complete_reply(reply));
            if common::now_ns() < submit_end {
                let wait_ms = if progressed {
                    0
                } else {
                    let now = common::now_ns();
                    let until = schedule
                        .as_ref()
                        .filter(|schedule| !schedule.due(now))
                        .map_or(submit_end, |schedule| submit_end.min(schedule.next()));
                    common::wait_ms(now, until)
                };
                completion_poller
                    .wait(&mut completion_events, wait_ms)
                    .expect("request completion wait");
                requests.poll_ready_with(|_, reply| complete_reply(reply));
            }
        }

        let drain_end = if paced {
            common::now_ns()
                + common::resolve_multi_reqrep_drain_timeout(request_timeout).as_nanos() as u64
        } else {
            submit_end + common::PHASE_DRAIN_LIMIT.as_nanos() as u64
        };
        let mut fencing = false;
        loop {
            let mut receive = |reply: Result<Vec<Message>, ZlinkError>| {
                if fencing {
                    let parts =
                        reply.unwrap_or_else(|error| panic!("request fence failed: {error}"));
                    assert!(
                        common::is_drain_fence(common::message_payload(&parts), message_size),
                        "invalid request fence reply"
                    );
                } else {
                    complete_reply(reply);
                }
            };
            while (requests.any_pending() || admissions.any_pending())
                && common::now_ns() < drain_end
            {
                let admission_ready = admissions.poll_ready();
                let mut progressed = !admission_ready.is_empty();
                for (_, result) in admission_ready {
                    result.unwrap_or_else(|error| panic!("request admission failed: {error}"));
                    if let Some(schedule) = &mut schedule {
                        schedule.admit(common::now_ns());
                    }
                }
                progressed |= requests.poll_ready_with(|_, reply| receive(reply)) > 0;
                if requests.any_pending() || admissions.any_pending() {
                    let wait_ms = if progressed {
                        0
                    } else {
                        common::wait_ms(common::now_ns(), drain_end).min(50)
                    };
                    completion_poller
                        .wait(&mut completion_events, wait_ms)
                        .expect("request completion drain wait");
                    requests.poll_ready_with(|_, reply| receive(reply));
                }
            }
            assert!(
                !requests.any_pending()
                    && !admissions.any_pending()
                    && (paced || common::now_ns() < drain_end),
                "request completion drain timed out"
            );
            if paced || fencing {
                break;
            }

            // Terminal active replies can include timeouts. Confirm each peer
            // received the active requests before allowing the paced phase.
            fencing = true;
            for (slot, sequence) in sequences.iter().copied().enumerate() {
                let now = common::now_ns();
                let remaining =
                    Duration::from_nanos(drain_end.saturating_sub(now)).as_millis() as u64;
                assert!(remaining > 0, "request fence drain timed out");
                common::encode_header_at(
                    &mut payload,
                    common::PHASE_DRAIN_FENCE,
                    message_size as u32,
                    sequence,
                    now,
                );
                let message = Message::try_from(payload.as_slice()).expect("request fence payload");
                let submission = submit(slot, message, Duration::from_millis(remaining))
                    .unwrap_or_else(|error| panic!("request fence submit failed: {error}"));
                if submission.result == SubmitResult::Backpressured {
                    admissions.insert(slot, submission.admitted);
                }
                requests.push(submission.reply);
            }
        }

        let mut result = latency.finish();
        if let Some(schedule) = &schedule {
            schedule.print(
                config.pattern,
                message_size,
                (active_sends, active_received, active_seconds),
                paced_received,
                latency_seconds,
            );
            result.count = active_received;
            break result;
        }
        active_received = result.count;
        assert!(active_sends > 0 && active_received > 0, "no active replies");
    }
}

/// Blocks until the runner sends STOP/QUIT after CLIENT_DONE.
/// Mirrors bindings/c/perf/multi/common/perf_multi_socket_reqrep.hpp:722-731.
fn wait_for_runner_stop_after_done() -> bool {
    let stdin = io::stdin();
    for line in stdin.lock().lines() {
        match line {
            Ok(line) if matches!(line.trim(), "STOP" | "QUIT") => return true,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
    false
}

fn configure_client_options<S>(socket: &S, settings: &common::MultiSettings)
where
    S: ClientCommonOptions,
{
    socket
        .set_send_timeout(settings.send_timeout_ms)
        .expect("send timeout");
    socket
        .set_receive_timeout(settings.receive_timeout_ms)
        .expect("recv timeout");
}

trait ClientCommonOptions {
    fn set_send_timeout(&self, timeout: i32) -> Result<(), ZlinkError>;
    fn set_receive_timeout(&self, timeout: i32) -> Result<(), ZlinkError>;
}

macro_rules! impl_client_common_options {
    ($($socket:ty),+ $(,)?) => {
        $(
            impl ClientCommonOptions for $socket {
                fn set_send_timeout(&self, timeout: i32) -> Result<(), ZlinkError> {
                    Ok(self.common_options().set_send_timeout(common::timeout_ms(timeout))?)
                }

                fn set_receive_timeout(&self, timeout: i32) -> Result<(), ZlinkError> {
                    Ok(self.common_options().set_receive_timeout(common::timeout_ms(timeout))?)
                }
            }
        )+
    };
}

impl_client_common_options!(DealerSocket, RouterSocket);

fn process_completion(
    outcome: Result<Vec<Message>, ZlinkError>,
    message_size: usize,
    end: u64,
    sample_start: Option<u64>,
    latency: &mut common::LatencyStats,
) -> u64 {
    match outcome {
        Ok(parts) => {
            let observed = common::now_ns();
            let payload = common::message_payload(&parts);
            u64::from(
                common::record_measurement_receive(
                    payload,
                    message_size,
                    observed,
                    end,
                    sample_start,
                    common::ReceivePath::Request,
                    latency,
                )
                .unwrap_or(false),
            )
        }
        Err(ZlinkError::Request(error))
            if error.code() == zlink::RequestResult::TimedOut || common::now_ns() >= end =>
        {
            0
        }
        Err(error) => panic!("request failed: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observe_drain(inject_delay: bool, check_timeouts: bool) {
        use std::sync::atomic::AtomicUsize;

        let active_successes = Arc::new(AtomicUsize::new(0));
        let active_timeouts = Arc::new(AtomicUsize::new(0));
        let paced_timeouts = Arc::new(AtomicUsize::new(0));
        let ctx = zlink::Context::new().unwrap();
        let router = ctx.create_router_socket().unwrap();
        let dealer = ctx.create_dealer_socket().unwrap();
        ctx.options().set_auto_hwm_enabled(false).unwrap();
        for options in [router.common_options(), dealer.common_options()] {
            options.set_send_high_water_mark(1 << 20).unwrap();
            options.set_receive_high_water_mark(1 << 20).unwrap();
        }
        let client_id = RoutingId::from(b"drain-client".as_slice());
        dealer.set_routing_id(&client_id).unwrap();
        let endpoint = "inproc://perf-request-drain-fence";
        router.bind(endpoint).unwrap();
        dealer.connect(endpoint).unwrap();
        let poller = Poller::new().unwrap();
        poller.add_socket(&dealer, POLLCOMPLETION, 0).unwrap();
        let sender = RequestClientSocket::Dealer(dealer);
        let first_active = std::sync::OnceLock::new();
        let first_paced = AtomicBool::new(false);
        let stop = AtomicBool::new(false);
        let (delayed, late_active) = thread::scope(|scope| {
            let server = scope.spawn({
                let stop = &stop;
                let first_active = &first_active;
                let first_paced = &first_paced;
                move || {
                    let poller = Poller::new().unwrap();
                    poller.add_socket(&router, POLLIN, 0).unwrap();
                    let mut events = [PollEvent::default()];
                    let mut delayed = false;
                    let mut stalled_active = false;
                    let mut stalled_paced = false;
                    let mut late_active = 0;
                    let mut request = zlink::Received::empty();
                    while !stop.load(Ordering::Acquire) {
                        if poller.wait(&mut events, 10).unwrap() == 0 {
                            continue;
                        }
                        if inject_delay
                            && !delayed
                            && first_active.get().is_some_and(|start: &Instant| {
                                start.elapsed() >= Duration::from_millis(800)
                            })
                        {
                            delayed = true;
                            thread::sleep(Duration::from_millis(900));
                        }
                        if check_timeouts && !stalled_active && first_active.get().is_some() {
                            stalled_active = true;
                            thread::sleep(Duration::from_millis(300));
                        }
                        if check_timeouts && !stalled_paced && first_paced.load(Ordering::Acquire) {
                            stalled_paced = true;
                            thread::sleep(Duration::from_millis(300));
                        }
                        if router.recv(&mut request, RecvFlags::DONT_WAIT).unwrap() {
                            assert_eq!(
                                request.routing_id().unwrap().as_bytes(),
                                client_id.as_bytes()
                            );
                            let phase =
                                common::decode_phase(common::message_payload(request.parts()));
                            if phase == common::PHASE_ACTIVE && first_paced.load(Ordering::Acquire)
                            {
                                late_active += 1;
                            }
                            assert!(reply_request(&request, stop));
                        }
                    }
                    (delayed, late_active)
                }
            });
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                measure_requests(
                    ReqRepConfig::dealer_router(),
                    64,
                    1,
                    Duration::from_millis(200),
                    1,
                    &poller,
                    |_, message, timeout| {
                        let phase = common::decode_phase(message.as_bytes());
                        let mut submission = sender.submit_request(message, timeout)?;
                        assert_eq!(submission.result, SubmitResult::Ok);
                        if phase == common::PHASE_ACTIVE {
                            first_active.get_or_init(Instant::now);
                            // Keep fixture admissions below HWM during the receive stall.
                            thread::sleep(Duration::from_millis(1));
                        } else if phase == common::PHASE_LATENCY {
                            first_paced.store(true, Ordering::Release);
                        }
                        if check_timeouts {
                            let active_successes = Arc::clone(&active_successes);
                            let active_timeouts = Arc::clone(&active_timeouts);
                            let paced_timeouts = Arc::clone(&paced_timeouts);
                            let reply = submission.reply;
                            submission.reply = Box::pin(async move {
                                let result = reply.await;
                                let timed_out = matches!(&result, Err(ZlinkError::Request(error))
                                    if error.code() == zlink::RequestResult::TimedOut);
                                if phase == common::PHASE_ACTIVE && result.is_ok() {
                                    active_successes.fetch_add(1, Ordering::Relaxed);
                                } else if phase == common::PHASE_ACTIVE && timed_out {
                                    active_timeouts.fetch_add(1, Ordering::Relaxed);
                                } else if phase == common::PHASE_LATENCY && timed_out {
                                    paced_timeouts.fetch_add(1, Ordering::Relaxed);
                                }
                                result
                            });
                        }
                        Ok(submission)
                    },
                )
            }));
            stop.store(true, Ordering::Release);
            let observed = server.join().unwrap();
            result.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            observed
        });
        let paced = first_paced.load(Ordering::Acquire);
        println!(
            "delay={inject_delay}, paced admission={paced}, late active requests on same route={late_active}"
        );
        assert!(paced);
        assert_eq!(delayed, inject_delay);
        assert_eq!(late_active, 0);
        if check_timeouts {
            let successes = active_successes.load(Ordering::Relaxed);
            let active = active_timeouts.load(Ordering::Relaxed);
            let paced = paced_timeouts.load(Ordering::Relaxed);
            println!(
                "300 ms delay: active successes={successes}, active timeouts={active}, paced timeouts={paced}"
            );
            assert!(paced > 0);
            assert!(successes > 0);
            assert_eq!(active, 0);
        }
    }

    #[test]
    fn request_drain_control_reaches_paced() {
        observe_drain(false, false);
    }

    #[test]
    fn request_drain_settles_the_server_before_paced_admission() {
        observe_drain(true, false);
    }

    #[test]
    fn active_request_survives_receive_delay() {
        observe_drain(false, true);
    }

    #[test]
    fn request_timeout_is_excluded() {
        let timeout = zlink::RequestError::new(zlink::RequestResult::TimedOut, libc::ETIMEDOUT);
        assert_eq!(
            process_completion(
                Err(timeout.into()),
                64,
                u64::MAX,
                None,
                &mut common::LatencyStats::new()
            ),
            0
        );
    }

    #[test]
    #[should_panic(expected = "request failed")]
    fn active_request_rejection_fails_the_case() {
        let error = zlink::RequestError::new(zlink::RequestResult::Rejected, 0);
        process_completion(
            Err(error.into()),
            64,
            u64::MAX,
            None,
            &mut common::LatencyStats::new(),
        );
    }

    #[test]
    fn socket_completion_wakes_reply_task() {
        let ctx = zlink::Context::new().unwrap();
        let router = ctx.create_router_socket().unwrap();
        router
            .common_options()
            .set_receive_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let endpoint = "inproc://perf-reqrep-reply-wake";
        router.bind(endpoint).unwrap();
        let dealer = ctx.create_dealer_socket().unwrap();
        dealer.connect(endpoint).unwrap();
        let poller = Poller::new().unwrap();
        poller.add_socket(&dealer, POLLCOMPLETION, 0).unwrap();
        let submission = dealer
            .request()
            .message(Message::try_from(b"request").unwrap())
            .timeout(Duration::from_secs(1))
            .submit()
            .unwrap();
        assert_eq!(submission.result, SubmitResult::Ok);
        let mut requests = common::ConcurrentTasks::new(1);
        requests.push(submission.reply);
        requests.poll_ready_with(|_, _| panic!("reply completed before the server replied"));

        let mut received = zlink::Received::empty();
        assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
        received
            .reply()
            .message(Message::try_from(b"reply").unwrap())
            .submit()
            .unwrap();

        let mut events = [PollEvent::default()];
        assert_eq!(poller.wait(&mut events, 1_000).unwrap(), 1);
        assert_eq!(events[0].source_kind, zlink::PollSourceKind::Socket);
        assert_eq!(events[0].slot, 0);
        assert_ne!(events[0].revents & POLLCOMPLETION, 0);
        assert_eq!(
            requests.poll_ready_with(|_, reply| {
                let parts = reply.unwrap();
                assert_eq!(parts.len(), 1);
                assert_eq!(parts[0].as_bytes(), b"reply");
            }),
            1
        );
        assert!(!requests.any_pending());
    }

    #[test]
    fn dropped_admission_leaves_the_reply_task_to_finish_the_request() {
        let ctx = zlink::Context::new().unwrap();
        let endpoint = "inproc://perf-reqrep-drop-admission";
        let dealer = ctx.create_dealer_socket().unwrap();
        dealer.common_options().set_immediate(true).unwrap();
        dealer.connect(endpoint).unwrap();
        let poller = Poller::new().unwrap();
        poller.add_socket(&dealer, POLLCOMPLETION, 0).unwrap();
        let submission = dealer
            .request()
            .message(Message::try_from(b"request").unwrap())
            .timeout(Duration::from_secs(1))
            .submit()
            .unwrap();
        assert_eq!(submission.result, SubmitResult::Backpressured);

        let mut requests = common::ConcurrentTasks::new(1);
        requests.push(submission.reply);
        requests.poll_ready_with(|_, _| panic!("reply completed before admission"));
        // The drop wakes the reply task without a socket event.
        drop(submission.admitted);
        requests.poll_ready_with(|_, _| panic!("dropping admission completed the reply"));

        let router = ctx.create_router_socket().unwrap();
        router
            .common_options()
            .set_receive_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        router.bind(endpoint).unwrap();
        let mut events = [PollEvent::default()];
        assert_eq!(poller.wait(&mut events, 1_000).unwrap(), 1);
        requests.poll_ready_with(|_, _| panic!("reply completed before the server replied"));

        let mut received = zlink::Received::empty();
        assert!(router.recv(&mut received, RecvFlags::NONE).unwrap());
        received
            .reply()
            .message(Message::try_from(b"reply").unwrap())
            .submit()
            .unwrap();
        assert_eq!(poller.wait(&mut events, 1_000).unwrap(), 1);
        assert_eq!(
            requests.poll_ready_with(|_, reply| {
                assert_eq!(reply.unwrap()[0].as_bytes(), b"reply");
            }),
            1
        );
        assert!(!requests.any_pending());
    }

    #[test]
    fn official_configs_keep_distinct_request_roles() {
        let dealer_router = ReqRepConfig::dealer_router();
        assert_eq!(dealer_router.pattern, "DEALER_ROUTER_REQREP");
        assert!(!dealer_router.router_clients);
        assert!(!dealer_router.server_has_routing_id);

        let router_router = ReqRepConfig::router_router();
        assert_eq!(router_router.pattern, "ROUTER_ROUTER_REQREP");
        assert!(router_router.router_clients);
        assert!(router_router.server_has_routing_id);
    }
}
