//! Single DEALER_ROUTER_REQREP throughput/latency benchmark.

use zlink_perf_single as common;
use zlink_perf_single::perf_terminal;

fn main() {
    let config = common::PerfConfig::from_env_and_args(common::BatchKind::RequestReply);
    let pattern = "DEALER_ROUTER_REQREP";
    let ctx = common::perf_context();
    let receiver = ctx.create_router_socket().expect("receiver");
    let sender = ctx.create_dealer_socket().expect("sender");

    sender
        .set_routing_id(&zlink::RoutingId::from(common::SENDER_ID))
        .expect("sender routing ID");

    if !common::connect_pair(pattern, &config, &receiver, &sender, true) {
        return;
    }

    let stats = common::run_reqrep(&config, &sender, &receiver, |message| {
        perf_terminal!(sender.request(), message, submit, config.part_count)
    });
    common::print_result(pattern, &config, stats);
}
