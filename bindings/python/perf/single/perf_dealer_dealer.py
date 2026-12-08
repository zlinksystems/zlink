import sys

import zlink

from perf_common import (
    connect_pair,
    parse_single_args,
    perf_context,
    run_one_way,
)


def main(argv=None):
    args = parse_single_args(sys.argv[1:] if argv is None else argv, pattern="DEALER_DEALER")
    with (
        perf_context() as ctx,
        zlink.create_dealer_socket(ctx) as receiver,
        zlink.create_dealer_socket(ctx) as sender,
        zlink.create_received() as storage,
    ):
        connect_pair(receiver, sender, args, "dealer-dealer")

        def submit(parts):
            sender.send().messages(*parts).submit_sync()

        run_one_way("DEALER_DEALER", args, submit, receiver.recv_into, storage, receiver.options)


if __name__ == "__main__":
    main()
