[English](./bindings-go-1.27.0.md) | [한국어](./bindings-go-1.27.0.ko.md)

# ZLink Go binding 1.27.0 release notes

Uses Core 1.27.0.

## Changes

- `subscription_at` calls Core once and returns no value for a missing index (#5752; `cc178a80b9`).
- Connection-attempt snapshots, `PollConnect`, and RoutingID accessors are available, and NUL handling in `LastEndpoint` is corrected (#5749; `db7d626a46`).
- Typed `MonitorStatus` flags are available, and the socket raw `RidDuplicatePolicy` is deprecated in favor of delegation (#5749; `b6c9f8d229`).
- STREAM exposes `CommonOptions`, and Router handover uses the common option owner (#5749; `bd2cde2536`, `2289962206`).
- Tokenless backpressure preserves the caller’s Message and is returned as the submit error (#6021; `b440782c67`).
- An empty `first_part()` returns `INVALID_STATE`/`EINVAL`, and resubmitting a consumed Message is rejected with `INVALID_HANDLE` (#5985, #6009; `be0f615b04`, `04787f08cd`).
- Invalid wait-token errno and late WRITABLE/completion records for ended tokens are handled (#6047, #6061; `49b0fa47de`, `358ec0c76f`).

## Core 1.27.0 included

- Wake the request completion owner only when the completion queue transitions from empty to non-empty, reducing redundant wakeups (#3560; `68a23494f4`).
- Report the required option size from `getsockopt` when the supplied buffer is too small (`22db582f2e`).
- Allow readiness queries on a registered poller to proceed while a socket is closing, instead of rejecting close with `BUSY` (#5402, #5514; `56db8d4a85`).
- Wake an empty request pipe reader after synchronizing public API submission, preventing a missed wakeup (#4724, #5027; `c27111972c`).
- Drain an already accepted final frame before closing the connection engine (#4889, #4984; `d3cab8d18f`).
- Preserve the signaler pair failure when its temporary directory cannot be created (#4891, #4981; `7648a71e29`).
