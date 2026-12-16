#[path = "perf_common.rs"]
mod common;

use std::io::{self, BufRead};
use std::time::Duration;
use zlink::{Message, SendFlags, SubmitResult};

fn main() {
    let args = common::MultiArgs::parse();
    let settings = common::MultiSettings::from_env();

    let ctx = common::perf_server_context();
    let pub_sock = ctx.create_pub_socket().expect("pub");
    common::apply_multi_hwm(&pub_sock, &settings);
    let nodrop = match std::env::var("PERF_MULTI_PUBSUB_XPUB_NODROP").as_deref() {
        Ok("1") => true,
        Ok("0") | Err(_) => false,
        _ => panic!("NODROP must be 0 or 1"),
    };
    pub_sock
        .pub_options()
        .set_no_drop(nodrop)
        .expect("publisher NODROP");
    pub_sock
        .common_options()
        .set_send_timeout(common::timeout_ms(settings.send_timeout_ms))
        .expect("sndtimeo");
    if matches!(args.transport.as_str(), "tls" | "wss") {
        let tls = common::resolve_perf_tls_paths().expect("TLS certs not found");
        common::setup_raw_tls_server(&pub_sock, &tls).expect("server tls");
    }
    let Some(bind_endpoint) = common::resolve_server_bind_endpoint("PUBSUB", &args.transport)
    else {
        return;
    };
    if let Err(err) = pub_sock.bind(&bind_endpoint) {
        if common::handle_transport_setup_error("PUBSUB", &args.transport, "bind", err) {
            return;
        }
        panic!("bind: {err}");
    }
    let endpoint = pub_sock.last_endpoint().expect("endpoint");
    common::print_ready(&endpoint);

    if !common::wait_for_start_stdin(args.msg_size) {
        return;
    }
    ctx.recalculate_auto_hwm().expect("recalculate auto hwm");

    let active_seconds = settings.duration_seconds;
    let latency_seconds = common::latency_seconds(active_seconds);
    let msg_size = args.msg_size;
    let payload_size = msg_size.max(common::HEADER_SIZE);
    let mut payload = vec![0u8; payload_size];
    let mut seq = 0u64;
    let publish = |data: &[u8], flags| {
        let operation = pub_sock
            .publish(common::PUBSUB_TOPIC)
            .message(Message::try_from(data).expect("publish body"));
        let operation = if common::measurement_part_count() == 2 {
            operation.message(Message::try_from(&[] as &[u8]).expect("empty measurement tail"))
        } else {
            operation
        };
        operation.flags(flags).submit()
    };
    let mut send = |phase| {
        seq += 1;
        common::encode_header(&mut payload, phase, msg_size as u32, seq);
        match publish(&payload, SendFlags::DONT_WAIT) {
            Ok(()) => {}
            Err(error) if error.code() == SubmitResult::Backpressured => {
                // Blocking publish waits for admission without a second poller.
                publish(&payload, SendFlags::NONE).expect("publish admission");
            }
            Err(error) => panic!("publish failed: {error}"),
        }
    };
    let stop = |phase| {
        pub_sock
            .common_options()
            .set_send_timeout(Some(common::STOP_TIMEOUT))
            .expect("stop timeout");
        publish(common::STOP_TOKEN, SendFlags::NONE).expect("publish stop");
        println!("PHASE_DONE,{msg_size},{phase}");
    };
    let deadline = common::now_ns() + active_seconds * common::SECOND_NS;
    let mut active_sends = 0;
    while common::now_ns() < deadline {
        send(common::PHASE_ACTIVE);
        active_sends += u64::from(common::now_ns() < deadline);
    }
    common::print_multi_auto_hwm_detail(&pub_sock, "endpoint", &args.transport, msg_size, "pub");
    stop(common::PHASE_ACTIVE);
    let received = common::read_phase_count("PHASE_PACED", msg_size);
    let (control_tx, control_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines() {
            let line = line.expect("phase control read");
            if line == format!("PHASE_CATCHUP,{msg_size}") {
                if control_tx.send((common::now_ns(), None)).is_err() {
                    return;
                }
            } else if let Some(count) = line.strip_prefix(&format!("PHASE_COMPLETE,{msg_size},")) {
                let _ = control_tx.send((
                    common::now_ns(),
                    Some(count.parse::<u64>().expect("phase count")),
                ));
                return;
            } else if matches!(line.trim(), "STOP" | "QUIT") {
                return;
            }
        }
    });
    let mut schedule = common::Schedule::new(common::now_ns(), received, active_seconds);
    let catch_up_deadline = schedule.epoch + latency_seconds * common::SECOND_NS;
    let mut end = catch_up_deadline + latency_seconds * common::SECOND_NS;
    let mut catch_up = None;
    loop {
        if catch_up.is_none() {
            if let Ok((when, None)) = control_rx.try_recv() {
                if when <= catch_up_deadline {
                    end = when + latency_seconds * common::SECOND_NS;
                    catch_up = Some((when - schedule.epoch) as f64 / common::SECOND_NS as f64);
                }
            }
        }
        let now = common::now_ns();
        if now >= end {
            break;
        }
        if schedule.due(now) {
            send(if catch_up.is_some() {
                common::PHASE_LATENCY
            } else {
                common::PHASE_WARMUP
            });
            schedule.admit(common::now_ns());
        } else {
            let ms = common::wait_ms(now, end.min(schedule.next()));
            if ms > 0 {
                if let Err(error) = zlink::poll(&mut [], ms) {
                    assert_eq!(error.internal_errno(), libc::EINTR, "paced wait: {error}");
                }
            }
        }
    }
    stop(common::PHASE_LATENCY);
    let paced_received = loop {
        let (_, count) = control_rx
            .recv_timeout(common::PUBSUB_DRAIN_LIMIT + Duration::from_secs(latency_seconds))
            .expect("phase completion");
        if let Some(count) = count {
            break count;
        }
    };
    schedule.print(
        "PUBSUB",
        msg_size,
        (active_sends, received, active_seconds),
        paced_received,
        latency_seconds,
        catch_up,
    );
    if schedule.late > 0 {
        println!(
            "REFERENCE,current,PUBSUB,{},{msg_size},sender_late,{}",
            args.transport, schedule.late
        );
    }
}
