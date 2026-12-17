//! Single PUBSUB throughput/latency benchmark.

use zlink_perf_single as common;
use zlink_perf_single::perf_terminal;

const TOPIC: &str = "bench";

fn main() {
    let config = common::PerfConfig::from_env_and_args(common::BatchKind::OneWay);
    let pattern = "PUBSUB";
    let ctx = common::perf_context();
    let sender = ctx.create_pub_socket().expect("sender");
    let receiver = ctx.create_sub_socket().expect("receiver");

    sender
        .pub_options()
        .set_no_drop(common::pubsub_no_drop())
        .expect("publisher no-drop");
    receiver.set_subscription("").expect("subscribe");

    if !common::connect_pair(pattern, &config, &sender, &receiver, false) {
        return;
    }

    let mut batch_receiver = common::BatchReceiver::new(&receiver, true);
    let stats = common::run_one_way(
        &config,
        |message| {
            perf_terminal!(sender.publish(TOPIC), message, submit, config.part_count)
                .expect("submit measurement")
        },
        |first, metrics| {
            let mut received = zlink::TopicMessage::empty();
            batch_receiver.receive(first, metrics.active_deadline(), |flags| {
                receiver.subscribe(&mut received, flags)
            });
            assert!(
                received.routing_id().is_none() && received.topic() == TOPIC,
                "invalid PUBSUB metadata"
            );
            metrics.record(received.parts());
        },
    );
    common::print_result(pattern, &config, stats);
}
