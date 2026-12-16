//! Shared multi-socket request/reply benchmark implementation.

use crate::common;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::{self, BufRead, Write};
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::task::{Context, Poll, Wake, Waker};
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

type RequestTask = Pin<Box<dyn Future<Output = Result<Vec<Message>, ZlinkError>> + Send>>;

type AdmissionTask = Pin<Box<dyn Future<Output = Result<(), SubmitError>> + Send>>;

struct ReplyTasks {
    by_socket: Vec<ReplySocket>,
    // The runner drives admission and Poller::wait on the same thread. Both
    // can wake reply Futures, and the runner drains this queue after each.
    ready_slots: mpsc::Receiver<usize>,
    pending: usize,
}

struct ReplySocket {
    futures: Vec<RequestTask>,
    wake: Arc<ReplyWake>,
    waker: Waker,
}

struct ReplyWake {
    slot: usize,
    ready_slots: mpsc::Sender<usize>,
    queued: AtomicBool,
}

impl Wake for ReplyWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            let _ = self.ready_slots.send(self.slot);
        }
    }
}

impl ReplyTasks {
    fn new(sockets: usize) -> Self {
        let (ready_tx, ready_slots) = mpsc::channel();
        Self {
            by_socket: (0..sockets)
                .map(|slot| {
                    let wake = Arc::new(ReplyWake {
                        slot,
                        ready_slots: ready_tx.clone(),
                        queued: AtomicBool::new(false),
                    });
                    ReplySocket {
                        futures: Vec::new(),
                        waker: Waker::from(Arc::clone(&wake)),
                        wake,
                    }
                })
                .collect(),
            ready_slots,
            pending: 0,
        }
    }

    fn push(
        &mut self,
        socket: usize,
        mut future: RequestTask,
        complete: &mut impl FnMut(Result<Vec<Message>, ZlinkError>),
    ) {
        let socket = &mut self.by_socket[socket];
        match future
            .as_mut()
            .poll(&mut Context::from_waker(&socket.waker))
        {
            Poll::Pending => {
                socket.futures.push(future);
                self.pending += 1;
            }
            Poll::Ready(output) => complete(output),
        }
    }

    fn poll_socket(
        &mut self,
        socket: usize,
        complete: &mut impl FnMut(Result<Vec<Message>, ZlinkError>),
    ) -> usize {
        let socket = &mut self.by_socket[socket];
        socket.wake.queued.store(false, Ordering::Release);
        let mut cx = Context::from_waker(&socket.waker);
        let futures = &mut socket.futures;
        let mut completed = 0;
        let mut index = 0;
        while index < futures.len() {
            if let Poll::Ready(output) = futures[index].as_mut().poll(&mut cx) {
                drop(futures.swap_remove(index));
                self.pending -= 1;
                completed += 1;
                complete(output);
            } else {
                index += 1;
            }
        }
        completed
    }

    fn poll_ready(&mut self, complete: &mut impl FnMut(Result<Vec<Message>, ZlinkError>)) -> usize {
        let mut completed = 0;
        while let Ok(socket) = self.ready_slots.try_recv() {
            completed += self.poll_socket(socket, complete);
        }
        completed
    }

    fn any_pending(&self) -> bool {
        self.pending != 0
    }
}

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

    let poller = Poller::new().expect("poller");
    poller.add_socket(&router, POLLIN, 0).expect("poller add");
    let mut events = [PollEvent::default()];
    let mut pending = VecDeque::new();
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
                .modify_socket(&router, wanted)
                .expect("reply interest");
            interest = wanted;
        }
        if poller.wait(&mut events, wait).expect("reply poll") == 0 {
            continue;
        }
        if events[0].revents & POLLIN != 0 {
            while !stop.load(Ordering::Acquire) {
                let mut request = zlink::Received::empty();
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
                if !by_route.is_empty() && by_route.contains_key(&route)
                    || !reply_request(&request, &stop)
                {
                    *by_route.entry(route).or_default() += 1;
                    pending.push_back(request);
                }
            }
        }
        if events[0].revents & POLLOUT != 0 {
            let request = pending.pop_front().expect("pending reply");
            if reply_request(&request, &stop) {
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

    let ready_timeout = common::resolve_multi_connect_ready_timeout();
    for monitor in &mut monitors {
        common::wait_monitor_ready(monitor, ready_timeout, "multi request client");
    }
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
    let mut completion_events = vec![PollEvent::default(); sockets.len().max(1)];

    let request_timeout = common::resolve_multi_reqrep_timeout();
    let payload_size = args.msg_size.max(common::HEADER_SIZE);
    let active_seconds = settings.duration_seconds;
    let latency_seconds = common::latency_seconds(active_seconds);
    let mut active_received = 0;
    let mut active_sends = 0;
    let mut schedule = None;
    let mut payload = vec![0u8; payload_size];
    let result = loop {
        let paced = active_received > 0;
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
        let mut sequences = vec![1u64; sockets.len()];
        let mut requests = ReplyTasks::new(sockets.len());
        let mut admissions = common::ConcurrentTasks::<AdmissionTask>::new(sockets.len());
        let mut latency = common::LatencyStats::new();
        let mut paced_received = 0;
        let sample_start = schedule.as_ref().map(|s| s.epoch + common::SETTLE_NS);
        let mut complete_reply = |completion| {
            paced_received +=
                process_completion(completion, args.msg_size, end, sample_start, &mut latency);
        };

        // Submit once per socket per turn, then progress both admission and reply
        // completions. This preserves continuous load without starving the poller.
        let submit_end = common::now_ns() + duration;
        while common::now_ns() < submit_end {
            let mut progressed = false;
            for _ in 0..sockets.len() {
                let now = common::now_ns();
                if now >= submit_end || schedule.as_ref().is_some_and(|schedule| !schedule.due(now))
                {
                    break;
                }
                let socket_index = sender;
                sender = (sender + 1) % sockets.len();
                let socket = &sockets[socket_index];
                if admissions.is_pending(socket_index) {
                    continue;
                }
                let sequence = sequences[socket_index];
                sequences[socket_index] = sequence.wrapping_add(1);
                common::encode_header(
                    &mut payload,
                    if paced { common::PHASE_LATENCY } else { common::PHASE_ACTIVE },
                    args.msg_size as u32,
                    sequence,
                );
                let message = Message::try_from(payload.as_slice()).expect("request payload");
                let submission = socket
                    .submit_request(message, request_timeout)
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
                requests.push(socket_index, submission.reply, &mut complete_reply);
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
            requests.poll_ready(&mut complete_reply);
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
                requests.poll_ready(&mut complete_reply);
            }
        }

        let drain_deadline =
            Instant::now() + common::resolve_multi_reqrep_drain_timeout(request_timeout);
        while (requests.any_pending() || admissions.any_pending())
            && Instant::now() < drain_deadline
        {
            let admission_ready = admissions.poll_ready();
            let mut progressed = !admission_ready.is_empty();
            for (_, result) in admission_ready {
                result.unwrap_or_else(|error| panic!("request admission failed: {error}"));
                if let Some(schedule) = &mut schedule {
                    schedule.admit(common::now_ns());
                }
            }
            progressed |= requests.poll_ready(&mut complete_reply) > 0;
            if requests.any_pending() || admissions.any_pending() {
                let wait_ms = if progressed {
                    0
                } else {
                    common::poll_timeout_until(drain_deadline).min(50)
                };
                completion_poller
                    .wait(&mut completion_events, wait_ms)
                    .expect("request completion drain wait");
                requests.poll_ready(&mut complete_reply);
            }
        }
        assert!(
            !requests.any_pending() && !admissions.any_pending(),
            "request completion drain timed out"
        );

        let mut result = latency.finish();
        if let Some(schedule) = &schedule {
            schedule.print(
                config.pattern,
                args.msg_size,
                (active_sends, active_received, active_seconds),
                paced_received,
                latency_seconds,
                None,
            );
            result.count = active_received;
            break result;
        }
        active_received = result.count;
        assert!(active_sends > 0 && active_received > 0, "no active replies");
    };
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
            let sent = common::decode_sent_ts_ns(payload);
            if sent <= 0 || sent as u64 > observed {
                return 0;
            }
            u64::from(common::record_measurement_receive(
                payload,
                message_size,
                observed,
                end,
                sample_start,
                2.0,
                latency,
            ))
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
        let mut requests = ReplyTasks::new(1);
        requests.push(0, submission.reply, &mut |_| {
            panic!("reply completed before the server replied")
        });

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
            requests.poll_ready(&mut |reply| {
                let parts = reply.unwrap();
                assert_eq!(parts.len(), 1);
                assert_eq!(parts[0].as_bytes(), b"reply");
            }),
            1
        );
        assert!(!requests.any_pending());
    }

    #[test]
    fn cancelled_admission_completes_reply_without_socket_event() {
        let ctx = zlink::Context::new().unwrap();
        let dealer = ctx.create_dealer_socket().unwrap();
        dealer.common_options().set_immediate(true).unwrap();
        dealer
            .connect("inproc://perf-reqrep-cancel-admission")
            .unwrap();
        let poller = Poller::new().unwrap();
        poller.add_socket(&dealer, POLLCOMPLETION, 0).unwrap();
        let submission = dealer
            .request()
            .message(Message::try_from(b"cancel request").unwrap())
            .submit()
            .unwrap();
        assert_eq!(submission.result, SubmitResult::Backpressured);

        let mut requests = ReplyTasks::new(1);
        requests.push(0, submission.reply, &mut |_| {
            panic!("reply completed before cancellation")
        });
        assert!(requests.any_pending());

        drop(submission.admitted);
        let mut events = [PollEvent::default()];
        let count = poller.wait(&mut events, 0).unwrap();
        assert_eq!(count, 0, "cancellation produced a socket event");
        let mut completed = Vec::new();
        assert_eq!(requests.poll_ready(&mut |reply| completed.push(reply)), 1);
        assert_eq!(completed.len(), 1, "cancellation must complete one reply");
        assert!(matches!(
            completed.as_slice(),
            [Err(ZlinkError::Submit(error))]
                if error.code() == SubmitResult::Terminated
                    && error.internal_errno() == libc::ECANCELED
        ));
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
