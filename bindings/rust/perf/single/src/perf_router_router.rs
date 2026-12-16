//! Single ROUTER_ROUTER throughput/latency benchmark.

use zlink_perf_single as common;
use zlink_perf_single::perf_terminal;

fn main() {
    let config = common::PerfConfig::from_env_and_args(common::BatchKind::OneWay);
    let pattern = "ROUTER_ROUTER";
    let ctx = common::perf_context();
    let receiver = ctx.create_router_socket().expect("receiver");
    let sender = ctx.create_router_socket().expect("sender");

    sender
        .set_routing_id(&zlink::RoutingId::from(common::SENDER_ID))
        .expect("sender routing ID");
    let target = zlink::RoutingId::from(b"RECEIVER");
    receiver
        .set_routing_id(&target)
        .expect("receiver routing ID");
    sender
        .router_options()
        .set_mandatory(true)
        .expect("sender mandatory routing");

    if !common::connect_pair(pattern, &config, &receiver, &sender, true) {
        return;
    }

    let mut batch_receiver = common::BatchReceiver::new(&receiver, false);
    let stats = common::run_one_way(
        &config,
        |message| {
            perf_terminal!(
                sender.send(&target),
                message,
                submit_sync,
                config.part_count
            )
            .expect("submit measurement")
        },
        |first, metrics| {
            let mut received = zlink::Received::empty();
            batch_receiver.receive(first, metrics.active_deadline(), |flags| {
                receiver.recv(&mut received, flags)
            });
            assert!(
                received
                    .routing_id()
                    .is_some_and(|id| id.as_bytes() == common::SENDER_ID)
                    && received.reply_token().is_none(),
                "invalid ROUTER metadata"
            );
            metrics.record(received.parts());
        },
    );
    common::print_result(pattern, &config, stats);
}
