[English](./bindings-java-1.27.0.md) | [한국어](./bindings-java-1.27.0.ko.md)

# ZLink Java binding 1.27.0 release notes

Uses Core 1.27.0.

## Changes

- `subscription_at` calls Core once and returns no value for a missing index (#5752; `127fb1c567`).
- An empty `first_part()` returns `INVALID_STATE`/`EINVAL`; reads from consumed or disposed messages return empty values, and copying returns an empty message (#5985, #6009; `be0f615b04`, `e64418eece`).
- Resubmitting a consumed Message is rejected with `INVALID_HANDLE` (#6009; `04787f08cd`).
- An invalid wait-token errno ends SEND and REQUEST with `INTERNAL_ERROR`/`EPROTO` (#6047; `49b0fa47de`).

## Core 1.27.0 included

- Wake the request completion owner only when the completion queue transitions from empty to non-empty, reducing redundant wakeups (#3560; `68a23494f4`).
- Report the required option size from `getsockopt` when the supplied buffer is too small (`22db582f2e`).
- Allow readiness queries on a registered poller to proceed while a socket is closing, instead of rejecting close with `BUSY` (#5402, #5514; `56db8d4a85`).
- Wake an empty request pipe reader after synchronizing public API submission, preventing a missed wakeup (#4724, #5027; `c27111972c`).
- Drain an already accepted final frame before closing the connection engine (#4889, #4984; `d3cab8d18f`).
- Preserve the signaler pair failure when its temporary directory cannot be created (#4891, #4981; `7648a71e29`).
