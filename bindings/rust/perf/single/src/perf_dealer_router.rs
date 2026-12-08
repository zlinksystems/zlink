//! Single DEALER_ROUTER throughput/latency benchmark.

use zlink_perf_single as common;
use zlink_perf_single::perf_terminal;

fn main() {
    let config = common::PerfConfig::from_env_and_args(common::BatchKind::OneWay);
    let pattern = "DEALER_ROUTER";
    let ctx = common::perf_context();
    let receiver = ctx.create_router_socket().expect("receiver");
    let sender = ctx.create_dealer_socket().expect("sender");

    sender
        .set_routing_id(&zlink::RoutingId::from(b"perf-sender"))
        .expect("sender routing ID");
    receiver
        .router_options()
        .set_mandatory(true)
        .expect("receiver mandatory routing");

    if !common::connect_pair(pattern, &config, &receiver, &sender, true) {
        return;
    }

    common::check_route(
        |message| {
            sender
                .send()
                .message(message)
                .submit_sync()
                .expect("routing check send")
        },
        &receiver,
        |reply, flags| sender.recv(reply, flags),
    );

    let mut received = zlink::Received::empty();
    let mut batch_receiver = common::BatchReceiver::new(&receiver, false);
    let stats = common::run_one_way(
        &config,
        |message| {
            perf_terminal!(sender.send(), message, submit_sync, config.part_count)
                .expect("submit measurement")
        },
        |first, metrics| {
            batch_receiver.receive(first, metrics.active_deadline(), |flags| {
                receiver.recv(&mut received, flags)
            });
            metrics.record(received.parts());
        },
    );
    common::print_result(pattern, &config, stats);
}
