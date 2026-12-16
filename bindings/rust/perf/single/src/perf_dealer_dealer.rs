//! Single DEALER_DEALER throughput/latency benchmark.

use zlink_perf_single as common;
use zlink_perf_single::perf_terminal;

fn main() {
    let config = common::PerfConfig::from_env_and_args(common::BatchKind::OneWay);
    let pattern = "DEALER_DEALER";
    let ctx = common::perf_context();
    let receiver = ctx.create_dealer_socket().expect("receiver");
    let sender = ctx.create_dealer_socket().expect("sender");

    if !common::connect_pair(pattern, &config, &receiver, &sender, false) {
        return;
    }

    let mut batch_receiver = common::BatchReceiver::new(&receiver, false);
    let stats = common::run_one_way(
        &config,
        |message| {
            perf_terminal!(sender.send(), message, submit_sync, config.part_count)
                .expect("submit measurement")
        },
        |first, metrics| {
            let mut received = zlink::Received::empty();
            batch_receiver.receive(first, metrics.active_deadline(), |flags| {
                receiver.recv(&mut received, flags)
            });
            assert!(received.routing_id().is_none(), "unexpected routing ID");
            metrics.record(received.parts());
        },
    );
    common::print_result(pattern, &config, stats);
}
