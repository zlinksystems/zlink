//! Single ROUTER_ROUTER_REQREP throughput/latency benchmark.

use zlink_perf_single as common;
use zlink_perf_single::perf_terminal;

fn main() {
    let config = common::PerfConfig::from_env_and_args(common::BatchKind::RequestReply);
    let pattern = "ROUTER_ROUTER_REQREP";
    let ctx = common::perf_context();
    let receiver = ctx.create_router_socket().expect("receiver");
    let sender = ctx.create_router_socket().expect("sender");

    sender
        .set_routing_id(&zlink::RoutingId::from(b"perf-sender"))
        .expect("sender routing ID");
    receiver
        .router_options()
        .set_mandatory(true)
        .expect("receiver mandatory routing");
    let target = zlink::RoutingId::from(b"perf-receiver");
    receiver
        .set_routing_id(&target)
        .expect("receiver routing ID");
    sender
        .router_options()
        .set_mandatory(true)
        .expect("sender mandatory routing");
    sender
        .router_options()
        .set_connect_routing_id(&target)
        .expect("connect routing ID");

    sender
        .router_options()
        .set_request_timeout(common::receive_timeout())
        .expect("request timeout");

    if !common::connect_pair(pattern, &config, &receiver, &sender, true) {
        return;
    }

    common::check_route(
        |message| {
            sender
                .send(&target)
                .message(message)
                .submit_sync()
                .expect("routing check send")
        },
        &receiver,
        |reply, flags| sender.recv(reply, flags),
    );

    let stats = common::run_reqrep(&config, &sender, &receiver, |message| {
        perf_terminal!(sender.request(&target), message, submit)
    });
    common::print_result(pattern, &config, stats);
}
