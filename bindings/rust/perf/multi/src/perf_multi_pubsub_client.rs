#[path = "perf_common.rs"]
mod common;

use std::collections::HashSet;
use std::io::{self, BufRead, Write};
use zlink::{
    POLLIN, PollEvent, Poller, RecvFlags, RecvResult, SocketMonitor, SubSocket, TopicMessage,
};

const DRAIN_QUIET_NS: u64 = 50_000_000;

fn main() {
    let args = common::MultiArgs::parse();
    let settings = common::MultiSettings::from_env();

    let ctx = common::perf_client_context();
    let mut sockets: Vec<SubSocket> = Vec::with_capacity(settings.clients);
    let mut monitors: Vec<SocketMonitor> = Vec::with_capacity(settings.clients);

    for _ in 0..settings.clients {
        let sub = ctx.create_sub_socket().expect("sub");
        // C parity: numeric HWM remains behind the manual-override gate.
        common::apply_multi_hwm(&sub, &settings);
        if matches!(args.transport.as_str(), "tls" | "wss") {
            let tls = common::resolve_perf_tls_paths().expect("TLS certs not found");
            common::setup_raw_tls_client(&sub, &tls).expect("client tls");
        }
        // C multi helper subscribes all topics before connect. Keep that order
        // so subscription state is present when the PUB endpoint sees us.
        sub.set_subscription("").expect("subscribe");
        let mon = common::open_connection_ready_monitor(&sub);
        sub.connect(&args.endpoint).expect("connect");
        sockets.push(sub);
        monitors.push(mon);
    }

    common::wait_monitors_ready(&mut monitors, 1, "multi pubsub client");

    println!("CLIENT_READY,{}", args.msg_size);
    io::stdout().flush().ok();

    if !common::wait_for_start_stdin(args.msg_size) {
        return;
    }
    ctx.recalculate_auto_hwm().expect("recalculate auto hwm");

    let msg_size = args.msg_size;
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines() {
            let line = line.expect("phase control read");
            for phase in [common::PHASE_ACTIVE, common::PHASE_LATENCY] {
                if line == format!("PHASE_DONE,{msg_size},{phase}") {
                    if done_tx.send((phase, common::now_ns())).is_err() {
                        return;
                    }
                }
            }
        }
    });

    let poller = Poller::new().expect("poller");
    for (index, socket) in sockets.iter().enumerate() {
        poller
            .add_socket(socket, POLLIN, index)
            .expect("poller add");
    }
    let mut events = vec![PollEvent::default(); sockets.len().max(1)];

    let active_seconds = settings.duration_seconds;
    let latency_seconds = common::latency_seconds(active_seconds);
    let mut active_counts = vec![0u64; sockets.len()];
    let mut sample_counts = vec![0u64; sockets.len()];
    let mut latency = common::LatencyStats::new();
    let mut topic_msg = TopicMessage::empty();

    let mut receive_phase = |phase, duration_ns, active_counts: &mut [u64]| {
        let mut last_payload = common::now_ns();
        let deadline = last_payload + duration_ns;
        let drain_deadline = deadline + common::PUBSUB_DRAIN_LIMIT.as_nanos() as u64;
        let mut stopped = HashSet::with_capacity(sockets.len());
        let mut done = None;
        loop {
            let now = common::now_ns();
            if let Ok((finished, when)) = done_rx.try_recv() {
                assert_eq!(finished, phase);
                if when < drain_deadline {
                    done = Some(when);
                }
            }
            if let Some(done_at) = done {
                if stopped.len() == sockets.len()
                    || (phase == common::PHASE_LATENCY || now >= deadline)
                        && now
                            .min(drain_deadline)
                            .saturating_sub(last_payload.max(done_at))
                            >= DRAIN_QUIET_NS
                {
                    return true;
                }
            }
            if now >= drain_deadline {
                return false;
            }
            let until = if phase == common::PHASE_ACTIVE && now < deadline {
                deadline
            } else if let Some(done_at) = done {
                (last_payload.max(done_at) + DRAIN_QUIET_NS).min(drain_deadline)
            } else {
                drain_deadline
            };
            let wait = (until - now).div_ceil(1_000_000).min(100) as i64;
            let n = match poller.wait(&mut events, wait) {
                Ok(n) => n,
                Err(error) if matches!(error.internal_errno(), libc::EINTR | libc::EAGAIN) => {
                    continue;
                }
                Err(error) => panic!("subscriber poll: {error}"),
            };
            for event in &events[..n] {
                if event.revents & POLLIN == 0 || event.slot >= sockets.len() {
                    continue;
                }
                let slot = event.slot;
                for _ in 0..common::MAX_BURST_PER_SENDER {
                    match sockets[slot].subscribe(&mut topic_msg, RecvFlags::DONT_WAIT) {
                        Ok(true) => {}
                        Ok(false) => break,
                        Err(err)
                            if err.code == RecvResult::NoData
                                || err.internal_errno() == libc::EINTR =>
                        {
                            break;
                        }
                        Err(err) => panic!("recv failed: {err}"),
                    }
                    let now = common::now_ns();
                    if now >= drain_deadline {
                        break;
                    }
                    last_payload = now;
                    if topic_msg.topic().len() != common::PUBSUB_TOPIC.len()
                        || topic_msg.routing_id().is_some()
                    {
                        continue;
                    }
                    let data = common::message_payload(topic_msg.parts());
                    assert!(!data.is_empty(), "invalid publish parts");
                    if common::is_stop_token(data) {
                        stopped.insert(slot);
                        continue;
                    }
                    if !common::is_valid_message(data, msg_size) {
                        continue;
                    }
                    let received_phase = common::decode_phase(data);
                    if phase == common::PHASE_ACTIVE {
                        if received_phase == phase && common::active_receive(now, deadline) {
                            active_counts[slot] += 1;
                        }
                    } else if common::record_one_way_sample(
                        &mut latency,
                        received_phase,
                        common::decode_sent_ts_ns(data),
                        now,
                    ) {
                        sample_counts[slot] += 1;
                    }
                }
            }
        }
    };
    assert!(
        receive_phase(
            common::PHASE_ACTIVE,
            active_seconds * common::SECOND_NS,
            &mut active_counts
        ),
        "pubsub receive drain timed out"
    );
    // The active rates are per subscriber. The publisher paces at the smallest.
    // Finish the active callback before borrowing its counts.
    let min_received = *active_counts.iter().min().expect("subscribers");
    assert!(min_received > 0, "subscriber received no active messages");
    println!("PHASE_DRAINED,{msg_size},{min_received}");
    let paced_drained = receive_phase(
        common::PHASE_LATENCY,
        common::SETTLE_NS + latency_seconds * common::SECOND_NS,
        &mut active_counts,
    );
    println!(
        "PHASE_COMPLETE,{msg_size},{}",
        sample_counts.iter().min().unwrap()
    );
    let mut final_stats = latency.finish();
    final_stats.count = active_counts.iter().sum();
    if let Some(socket) = sockets.first() {
        common::print_multi_auto_hwm_detail(
            socket,
            "endpoint",
            &args.transport,
            args.msg_size,
            "sub",
        );
    }
    if paced_drained {
        common::print_result(
            "PUBSUB",
            &args.transport,
            msg_size,
            active_seconds,
            &final_stats,
        );
    } else {
        let key = format!("RESULT,current,PUBSUB,{},{msg_size}", args.transport);
        let phase = common::build_phase_result("PUBSUB", msg_size, active_seconds, &final_stats);
        common::print_invalid_latency(&key, &phase, "paced_drain_timeout");
    }
    println!("CLIENT_DONE,{msg_size}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pubsub_samples_slow_subscriber() {
        let mut latency = common::LatencyStats::new();
        // Only two of the scheduled 80 samples arrive, both during drain.
        let epoch = 100;
        let start = epoch + common::SETTLE_NS;
        let end = start + common::SECOND_NS;
        for (sent, delay) in [
            (start - 1, 1_200_000_000),
            (start, 1_200_000_000),
            (end - 1, 1_400_000_000),
        ] {
            common::record_one_way_sample(
                &mut latency,
                common::one_way_phase(sent, epoch),
                sent as i64,
                sent + delay,
            );
        }
        let mut stats = latency.finish();
        stats.count = 100;
        assert!(stats.is_valid(), "slow subscriber latency must be valid");
        assert_eq!(stats.latency_count, 2);
        assert_eq!(stats.mean_ns, 1_300_000_000.0);
    }

    #[test]
    fn multi_no_latency_samples() {
        const CHILD: &str = "ZLINK_TEST_EMPTY_PACED";
        if std::env::var_os(CHILD).is_some() {
            let mut stats = common::LatencyStats::new().finish();
            stats.count = 100;
            for pattern in [
                "PUBSUB",
                "DEALER_DEALER",
                "DEALER_ROUTER_SENDSEND",
                "ROUTER_ROUTER_REQREP",
            ] {
                common::print_result(pattern, "tcp", 64, 1, &stats);
            }
            return;
        }

        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::multi_no_latency_samples", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        let output = String::from_utf8(child.stdout).unwrap();
        for metric in [
            "throughput,100.000",
            "latency,invalid:no_latency_samples",
            "latency_p95,invalid:no_latency_samples",
            "latency_p99,invalid:no_latency_samples",
        ] {
            assert_eq!(
                output
                    .lines()
                    .filter(|line| line.ends_with(&format!(",64,{metric}")))
                    .count(),
                4,
                "{output}"
            );
        }
    }
}
