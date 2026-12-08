[English](./bindings-rust-1.27.0.md) | [한국어](./bindings-rust-1.27.0.ko.md)

# ZLink Rust binding 1.27.0 release notes

Uses Core 1.27.0.

## Changes

- `subscription_at` calls Core once and returns no value for a missing index (#5752; `cc178a80b9`).
- `internal_errno` is added while `native_errno` remains as a deprecated delegate; connection-attempt snapshots and `POLLCONNECT` are available (#5746; `53f4748c77`, `55657e6015`).
- Endpoint length and Duration conversions are rejected, and socket, Message, option, ownership, and submission-error contracts are aligned (#5746; `55657e6015`, `c9daf7c6f9`, `eeac931b32`).
- Single-part receive uses the spec name (#5746; `5fe47caa33`). The deprecated socket constructor aliases (`pair_socket` to `stream_socket`) stay available as `#[deprecated]` delegates to `create_<kind>_socket()` (#6524).
- An early SEND WRITABLE is joined with its submission before progress (`54c5a9a21d`).

## Core 1.27.0 included

- Wake the request completion owner only when the completion queue transitions from empty to non-empty, reducing redundant wakeups (#3560; `68a23494f4`).
- Report the required option size from `getsockopt` when the supplied buffer is too small (`22db582f2e`).
- Allow readiness queries on a registered poller to proceed while a socket is closing, instead of rejecting close with `BUSY` (#5402, #5514; `56db8d4a85`).
- Wake an empty request pipe reader after synchronizing public API submission, preventing a missed wakeup (#4724, #5027; `c27111972c`).
- Drain an already accepted final frame before closing the connection engine (#4889, #4984; `d3cab8d18f`).
- Preserve the signaler pair failure when its temporary directory cannot be created (#4891, #4981; `7648a71e29`).
