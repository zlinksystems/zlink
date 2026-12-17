import sys

import zlink

from perf_common import (
    connect_pair,
    env_int,
    parse_single_args,
    perf_context,
    run_one_way,
)
from perf_metrics import idle_wait_ms


TOPIC = "bench"


def main(argv=None):
    args = parse_single_args(sys.argv[1:] if argv is None else argv, pattern="PUBSUB")
    with (
        perf_context() as ctx,
        zlink.create_pub_socket(ctx) as publisher,
        zlink.create_sub_socket(ctx) as subscriber,
        zlink.create_topic_message() as storage,
    ):
        publisher.pub_options.no_drop = bool(env_int("PERF_SINGLE_PUBSUB_XPUB_NODROP", 1))
        subscriber.set_subscription(b"")
        connect_pair(publisher, subscriber, args, "pubsub", bind_sender=True)
        idle_wait_ms(max(0, env_int("PERF_SINGLE_PUBSUB_READY_SETTLE_MS", 1000)))

        topic = TOPIC.encode("ascii")

        def submit(parts):
            publisher.publish(topic).messages(*parts).submit()

        run_one_way(
            "PUBSUB", args, submit, subscriber.subscribe_into, storage, subscriber.options,
            topic=TOPIC,
        )


if __name__ == "__main__":
    main()
