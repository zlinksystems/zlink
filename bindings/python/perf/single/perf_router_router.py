import sys

import zlink

from perf_common import (
    connect_pair,
    parse_single_args,
    perf_context,
    run_one_way,
)


def main(argv=None):
    args = parse_single_args(sys.argv[1:] if argv is None else argv, pattern="ROUTER_ROUTER")
    with (
        perf_context() as ctx,
        zlink.create_router_socket(ctx) as receiver,
        zlink.create_router_socket(ctx) as sender,
        zlink.create_received() as storage,
    ):
        receiver.set_routing_id(b"SERVER")
        sender.set_routing_id(b"CLIENT")
        sender.router_options.connect_routing_id = b"SERVER"
        sender.router_options.mandatory = True
        receiver.router_options.mandatory = True
        connect_pair(receiver, sender, args, "router-router")

        def submit(parts):
            sender.send(b"SERVER").messages(*parts).submit_sync()

        run_one_way(
            "ROUTER_ROUTER", args, submit, receiver.recv_into, storage, receiver.options,
            routing_probe=True,
        )


if __name__ == "__main__":
    main()
