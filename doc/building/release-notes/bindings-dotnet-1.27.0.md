[English](./bindings-dotnet-1.27.0.md) | [한국어](./bindings-dotnet-1.27.0.ko.md)

# ZLink .NET binding 1.27.0 release notes

Uses Core 1.27.0.

## Changes

- `subscription_at` calls Core once and represents a missing index as `null` (#5752; `229970137d`).
- Reads from consumed or disposed messages return empty values, copying returns an empty message, and resubmission is rejected with `INVALID_HANDLE` (#6009; `e64418eece`, `04787f08cd`).
- An invalid wait-token errno ends SEND and REQUEST with `INTERNAL_ERROR`/`EPROTO` (#6047; `826c2d1c9f`).
- Retried request submission returns backpressure as a result, and timer wakes no longer overfill the semaphore (#5211; `f562648624`).

## Core 1.27.0 included

- Wake the request completion owner only when the completion queue transitions from empty to non-empty, reducing redundant wakeups (#3560; `68a23494f4`).
- Report the required option size from `getsockopt` when the supplied buffer is too small (`22db582f2e`).
- Allow readiness queries on a registered poller to proceed while a socket is closing, instead of rejecting close with `BUSY` (#5402, #5514; `56db8d4a85`).
- Wake an empty request pipe reader after synchronizing public API submission, preventing a missed wakeup (#4724, #5027; `c27111972c`).
- Drain an already accepted final frame before closing the connection engine (#4889, #4984; `d3cab8d18f`).
- Preserve the signaler pair failure when its temporary directory cannot be created (#4891, #4981; `7648a71e29`).
