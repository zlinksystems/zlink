[English](./bindings-cpp-1.27.0.md) | [한국어](./bindings-cpp-1.27.0.ko.md)

# ZLink C++ binding 1.27.0 release notes

Uses Core 1.27.0.

## Changes

- `subscription_at` calls Core once and represents a missing index as `std::optional` (or `false` for the output-parameter overload) (#5752; `229970137d`).
- An empty `first_part()` returns `INVALID_STATE`/`EINVAL`; multipart messages return their first part (#5984; `805f63c4a1`).
- Resubmitting a consumed `message_t` is rejected with `INVALID_HANDLE` (#6009; `47c5b0c75d`).
- Async SEND returns tokenless backpressure as the submit error and preserves lvalue parts (#6021, #6032, #6038; `59ba71e647`, `c17c91a7c0`).
- An invalid wait-token errno ends SEND and REQUEST with `INTERNAL_ERROR`/`EPROTO`; late WRITABLE and completion records for an ended token are discarded (#6047, #6061; `49b0fa47de`, `358ec0c76f`).

## Core 1.27.0 included

- Wake the request completion owner only when the completion queue transitions from empty to non-empty, reducing redundant wakeups (#3560; `68a23494f4`).
- Report the required option size from `getsockopt` when the supplied buffer is too small (`22db582f2e`).
- Allow readiness queries on a registered poller to proceed while a socket is closing, instead of rejecting close with `BUSY` (#5402, #5514; `56db8d4a85`).
- Wake an empty request pipe reader after synchronizing public API submission, preventing a missed wakeup (#4724, #5027; `c27111972c`).
- Drain an already accepted final frame before closing the connection engine (#4889, #4984; `d3cab8d18f`).
- Preserve the signaler pair failure when its temporary directory cannot be created (#4891, #4981; `7648a71e29`).
