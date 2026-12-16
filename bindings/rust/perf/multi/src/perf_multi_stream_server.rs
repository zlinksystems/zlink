#[path = "perf_common.rs"]
mod common;

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use zlink::{
    Message, POLLCOMPLETION, POLLIN, PollEvent, Poller, RecvFlags, RecvResult, StreamPacket,
    StreamRecvMode, SubmitResult,
};

fn build_packet_frame(header: &[u8], body: &[u8]) -> Message {
    let mut packet = Message::with_size(6 + header.len() + body.len()).expect("packet");
    let frame = packet.data_mut();
    frame[0..2].copy_from_slice(&(header.len() as u16).to_be_bytes());
    frame[2..6].copy_from_slice(&(body.len() as u32).to_be_bytes());
    frame[6..6 + header.len()].copy_from_slice(header);
    frame[6 + header.len()..].copy_from_slice(body);
    packet
}

fn main() {
    let args = common::MultiArgs::parse();
    let settings = common::MultiSettings::from_env();
    let ctx = common::perf_server_context();
    let stream = ctx.create_stream_socket().expect("stream");
    // C parity: numeric HWM remains behind the manual-override gate.
    common::apply_multi_hwm(&stream, &settings);
    stream
        .common_options()
        .set_send_timeout(common::timeout_ms(settings.send_timeout_ms))
        .expect("sndtimeo");
    stream
        .common_options()
        .set_receive_timeout(common::timeout_ms(settings.receive_timeout_ms))
        .expect("rcvtimeo");
    stream
        .common_options()
        .set_tcp_no_delay(true)
        .expect("tcp_no_delay");
    stream
        .stream_options()
        .set_recv_mode(StreamRecvMode::Packet)
        .expect("stream packet receive mode");
    let mut ready_monitor = common::open_connection_ready_monitor(&stream);
    let Some(bind_endpoint) = common::resolve_server_bind_endpoint("STREAM", &args.transport)
    else {
        return;
    };
    if matches!(args.transport.as_str(), "tls" | "wss") {
        let tls = common::resolve_perf_tls_paths().expect("TLS certs not found");
        common::setup_raw_tls_server(&stream, &tls).expect("stream tls");
    }
    if let Err(err) = stream.bind(&bind_endpoint) {
        if common::handle_transport_setup_error("STREAM", &args.transport, "bind", err) {
            return;
        }
        panic!("bind: {err}");
    }
    let endpoint = stream.last_endpoint().expect("endpoint");
    common::print_ready(&endpoint);
    if !common::wait_for_start_stdin(args.msg_size) {
        return;
    }
    // CLIENT_READY proves the raw peers completed their side of connect. Confirm
    // the target-side event count before applying the connected-pipe HWM.
    common::wait_monitor_ready_count(
        &mut ready_monitor,
        settings.clients,
        common::resolve_multi_connect_ready_timeout(),
        "multi stream server",
    );
    ctx.recalculate_auto_hwm().expect("recalculate auto hwm");
    // STREAM's ready-count barrier proves all application pipes are attached.
    common::print_multi_auto_hwm_detail(
        &stream,
        "endpoint",
        &args.transport,
        args.msg_size,
        "stream",
    );
    common::print_server_start_ready(args.msg_size);
    let stopping = Arc::new(AtomicBool::new(false));
    let control_stopping = Arc::clone(&stopping);
    std::thread::spawn(move || {
        common::wait_for_stop_stdin();
        control_stopping.store(true, Ordering::Release);
    });
    let mut tasks = common::ConcurrentTasks::new(settings.clients);
    let poller = Poller::new().expect("poller");
    let mut interest = POLLIN | POLLCOMPLETION;
    poller.add_socket(&stream, interest, 0).expect("poller add");
    let mut events = [PollEvent::default()];
    let mut drain_deadline = None;
    let mut packet = StreamPacket::empty();
    loop {
        let stop = stopping.load(Ordering::Acquire);
        let wait = if stop {
            if !tasks.any_pending() {
                break;
            }
            let end =
                *drain_deadline.get_or_insert_with(|| Instant::now() + Duration::from_secs(10));
            assert!(Instant::now() < end, "stream admission drain timed out");
            common::poll_timeout_until(end).min(100)
        } else {
            100
        };
        // Each raw connection can have only one unresolved echo.
        let wanted = if stop || tasks.pending_count() == settings.clients {
            POLLCOMPLETION
        } else {
            POLLIN | POLLCOMPLETION
        };
        if wanted != interest {
            poller
                .modify_socket(&stream, wanted)
                .expect("stream interest");
            interest = wanted;
        }
        match poller.wait(&mut events, wait) {
            Ok(0) => continue,
            Ok(_) => {}
            Err(err) if err.internal_errno() == libc::EINTR => continue,
            Err(err) => panic!("stream poll: {err}"),
        }
        if events[0].revents & POLLCOMPLETION != 0 {
            tasks.poll_ready_with(|_, result: Result<(), zlink::SubmitError>| {
                result.expect("stream echo admission");
            });
        }
        if events[0].revents & POLLIN == 0 {
            continue;
        }
        while tasks.pending_count() < settings.clients && !stopping.load(Ordering::Acquire) {
            match stream.recv_packet(&mut packet, RecvFlags::DONT_WAIT) {
                Ok(true) => {}
                Ok(false) => break,
                Err(err) if err.code() == RecvResult::NoData => break,
                Err(err) => panic!("stream receive: {err}"),
            }
            let route = packet.routing_id().expect("stream route");
            assert!(!route.is_empty(), "empty stream route");
            let body = packet.body().expect("stream body").as_bytes();
            if common::is_stop_token(body) {
                stopping.store(true, Ordering::Release);
                break;
            }
            let header = packet.header().expect("stream header").as_bytes();
            let submission = stream
                .send(route)
                .message(build_packet_frame(header, body))
                .submit()
                .expect("stream echo submit");
            if submission.result == SubmitResult::Backpressured {
                tasks.push(submission.admitted);
            }
        }
    }
}
