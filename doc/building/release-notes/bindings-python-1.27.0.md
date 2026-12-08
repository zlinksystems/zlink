[English](./bindings-python-1.27.0.md) | [한국어](./bindings-python-1.27.0.ko.md)

# ZLink Python binding 1.27.0 release notes

Uses Core 1.27.0.

## Changes

- `ReceivedMessage.read_into(buffer, offset=0)` is added and works with ctypes-owned received parts; received multipart subscriptions use the native path (#5748, #6189; `fab9993171`, `1c594db4bb`, `4d2c9e62b1`).
- Sending a Message consumes it when Core accepts it and preserves it on synchronous rejection. Tokenless backpressure is returned as the submit result (#5929, #6021; `0627b26ef3`, `beed4294ea`).
- An empty `first_part()` returns `INVALID_STATE`/`EINVAL` (#5931; `c66f8491de`).
- Connection-attempt snapshots, `POLLCONNECT`, typed monitor fields, RoutingId equality, and corrected timeout-range behavior are available (#5752; `c61e31866c`).
- `ZlinkError.internal_errno` is the canonical property, with `native_errno` retained as a deprecated delegate; `SubscriptionEvent.routing_id` uses `RoutingId` (#5752; `f058d2ccb9`).
- `subscription_at` calls Core once and returns no value for a missing index; the remaining ctypes, reply-after-close, and rejected-submit paths are corrected (#5752; `cc178a80b9`, `a840fa19e1`).
- Invalid wait-token errno ends SEND and REQUEST, and late records for ended tokens do not join the next registration (#6047, #6061; `826c2d1c9f`, `54f6443860`).

## Core 1.27.0 included

- Wake the request completion owner only when the completion queue transitions from empty to non-empty, reducing redundant wakeups (#3560; `68a23494f4`).
- Report the required option size from `getsockopt` when the supplied buffer is too small (`22db582f2e`).
- Allow readiness queries on a registered poller to proceed while a socket is closing, instead of rejecting close with `BUSY` (#5402, #5514; `56db8d4a85`).
- Wake an empty request pipe reader after synchronizing public API submission, preventing a missed wakeup (#4724, #5027; `c27111972c`).
- Drain an already accepted final frame before closing the connection engine (#4889, #4984; `d3cab8d18f`).
- Preserve the signaler pair failure when its temporary directory cannot be created (#4891, #4981; `7648a71e29`).
