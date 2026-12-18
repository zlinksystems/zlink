#[path = "../src/perf_common.rs"]
mod common;

use zlink::{POLLIN, Poller, SendSubmission, SubmitResult};

#[test]
#[should_panic(expected = "send or echo drain timed out")]
fn an_idle_socket_does_not_settle_a_missing_echo() {
    let ctx = zlink::Context::new().unwrap();
    let socket = ctx.create_pair_socket().unwrap();
    let poller = Poller::new().unwrap();
    poller.add_socket(&socket, POLLIN, 0).unwrap();
    let args = common::MultiArgs {
        transport: "inproc".into(),
        msg_size: 64,
        endpoint: String::new(),
    };
    let mut stats = common::LatencyStats::new();
    common::run_send_phase(
        &args,
        &poller,
        1,
        100_000_000,
        common::SendPhase {
            end: common::now_ns() + 10_000_000,
            echo: true,
            schedule: None,
        },
        |_, _| SendSubmission {
            result: SubmitResult::Ok,
            admitted: Box::pin(std::future::ready(Ok(()))),
        },
        |_, _| false,
        &mut stats,
    );
}

#[test]
fn deferred_admissions_remain_ready_for_the_next_deadline() {
    let mut tasks = common::ConcurrentTasks::new(2);
    tasks.insert(0, std::future::ready(1));
    tasks.insert(1, std::future::ready(2));
    let mut accepted = Vec::new();
    let completed = tasks.poll_ready_while(|slot, value| {
        accepted.push((slot, value));
        false
    });
    assert_eq!(completed, 1);
    assert_eq!(accepted, [(0, 1)]);
    assert_eq!(tasks.poll_ready(), [(1, 2)]);
    assert!(!tasks.any_pending());
}

// Phase 4 is the wire value in the C reference.
const FENCE_PHASE: u8 = 4;

fn observe_echo_drain(inject_delay: bool) {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;
    use std::time::Duration;
    use zlink::{POLLCOMPLETION, PollEvent, Received, RecvFlags, RoutingId};

    let ctx = zlink::Context::new().unwrap();
    let router = ctx.create_router_socket().unwrap();
    let dealer = ctx.create_dealer_socket().unwrap();
    ctx.options().set_auto_hwm_enabled(false).unwrap();
    for options in [router.common_options(), dealer.common_options()] {
        options.set_send_high_water_mark(1 << 20).unwrap();
        options.set_receive_high_water_mark(1 << 20).unwrap();
    }
    let client_id = RoutingId::from(b"echo-drain-client".as_slice());
    dealer.set_routing_id(&client_id).unwrap();
    let endpoint = "inproc://perf-echo-drain-fence";
    router.bind(endpoint).unwrap();
    dealer.connect(endpoint).unwrap();
    let poller = Poller::new().unwrap();
    poller
        .add_socket(&dealer, POLLIN | POLLCOMPLETION, 0)
        .unwrap();
    let args = common::MultiArgs {
        transport: "inproc".into(),
        msg_size: 64,
        endpoint: endpoint.into(),
    };
    let stop = AtomicBool::new(false);
    let first_paced = AtomicBool::new(false);
    let first_active = std::sync::OnceLock::new();
    let end = common::now_ns() + common::SECOND_NS;
    let (delayed, late_active, fences, echoed_fences) = thread::scope(|scope| {
        let server = scope.spawn({
            let stop = &stop;
            let first_active = &first_active;
            let first_paced = &first_paced;
            move || {
                let poller = Poller::new().unwrap();
                poller.add_socket(&router, POLLIN, 0).unwrap();
                let mut events = [PollEvent::default()];
                let mut delayed = false;
                let mut late_active = 0;
                let mut fences = 0;
                let mut received = Received::empty();
                while !stop.load(Ordering::Acquire) {
                    if poller.wait(&mut events, 10).unwrap() == 0 {
                        continue;
                    }
                    if inject_delay
                        && !delayed
                        && first_active
                            .get()
                            .is_some_and(|start: &std::time::Instant| {
                                start.elapsed() >= Duration::from_millis(800)
                            })
                    {
                        delayed = true;
                        thread::sleep(Duration::from_millis(900));
                    }
                    if router.recv(&mut received, RecvFlags::DONT_WAIT).unwrap() {
                        assert_eq!(
                            received.routing_id().unwrap().as_bytes(),
                            client_id.as_bytes()
                        );
                        let phase = common::decode_phase(common::message_payload(received.parts()));
                        if phase == common::PHASE_ACTIVE && first_paced.load(Ordering::Acquire) {
                            late_active += 1;
                        }
                        if phase == FENCE_PHASE {
                            assert!(!first_paced.load(Ordering::Acquire));
                            fences += 1;
                        }
                        let mut parts = received.parts().iter();
                        let mut send = received
                            .send()
                            .message(parts.next().unwrap().try_clone().unwrap());
                        for part in parts {
                            send = send.message(part.try_clone().unwrap());
                        }
                        send.submit_sync().unwrap();
                    }
                }
                (delayed, late_active, fences)
            }
        });
        let mut echoed_fences = 0;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let submit = |_, message: zlink::Message| {
                let phase = common::decode_phase(message.as_bytes());
                let submission = perf_submit_measurement_async!(dealer.send(), message).unwrap();
                assert_eq!(submission.result, SubmitResult::Ok);
                if phase == common::PHASE_ACTIVE {
                    first_active.get_or_init(std::time::Instant::now);
                    thread::sleep(Duration::from_millis(1));
                } else if phase == common::PHASE_LATENCY {
                    first_paced.store(true, Ordering::Release);
                }
                submission
            };
            let mut receive = |_, received: &mut Received| {
                if dealer.recv(received, RecvFlags::DONT_WAIT).unwrap() {
                    if common::decode_phase(common::message_payload(received.parts()))
                        == FENCE_PHASE
                    {
                        assert!(!first_paced.load(Ordering::Acquire));
                        echoed_fences += 1;
                    }
                    true
                } else {
                    false
                }
            };
            let drain_ns = 5 * common::SECOND_NS;
            let mut stats = common::LatencyStats::new();
            common::run_send_phase(
                &args,
                &poller,
                1,
                drain_ns,
                common::SendPhase {
                    end,
                    echo: true,
                    schedule: None,
                },
                submit,
                &mut receive,
                &mut stats,
            );
            let active = stats.finish().count;
            assert!(active > 0);
            let mut schedule = common::Schedule::new(common::now_ns(), active, 1);
            common::run_send_phase(
                &args,
                &poller,
                1,
                drain_ns,
                common::SendPhase {
                    end: schedule.epoch + common::SETTLE_NS + common::SECOND_NS,
                    echo: true,
                    schedule: Some(&mut schedule),
                },
                submit,
                &mut receive,
                &mut common::LatencyStats::new(),
            );
        }));
        stop.store(true, Ordering::Release);
        let (delayed, late_active, fences) = server.join().unwrap();
        result.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        (delayed, late_active, fences, echoed_fences)
    });
    let paced = first_paced.load(Ordering::Acquire);
    println!(
        "delay={inject_delay}, paced admission={paced}, late active on same route={late_active}, fence requests={fences}, fence replies={echoed_fences}"
    );
    assert!(paced);
    assert_eq!(delayed, inject_delay);
    assert_eq!(late_active, 0);
    assert_eq!((fences, echoed_fences), (1, 1));
}

#[test]
fn echo_drain_control_reaches_paced() {
    observe_echo_drain(false);
}

#[test]
fn echo_drain_settles_the_server_before_paced_admission() {
    observe_echo_drain(true);
}
