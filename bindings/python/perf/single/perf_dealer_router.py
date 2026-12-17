import sys

import zlink

from perf_common import (
    connect_pair,
    parse_single_args,
    perf_context,
    run_one_way,
)


def main(argv=None):
    args = parse_single_args(sys.argv[1:] if argv is None else argv, pattern="DEALER_ROUTER")
    with (
        perf_context() as ctx,
        zlink.create_router_socket(ctx) as router,
        zlink.create_dealer_socket(ctx) as dealer,
        zlink.create_received() as storage,
    ):
        dealer.set_routing_id(b"SENDER")
        connect_pair(router, dealer, args, "dealer-router")

        def submit(parts):
            dealer.send().messages(*parts).submit_sync()

        run_one_way(
            "DEALER_ROUTER", args, submit, router.recv_into, storage, router.options,
            sender_id=b"SENDER",
        )


if __name__ == "__main__":
    main()
