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
