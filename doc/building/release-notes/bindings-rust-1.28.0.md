[English](./bindings-rust-1.28.0.md) | [한국어](./bindings-rust-1.28.0.ko.md)

# ZLink Rust binding 1.28.0 release notes

Uses Core 1.28.0.

## Changes

- Reused the header and body messages in `StreamPacket` during STREAM receive, improving performance. The public API, wire format, configuration keys, and ownership contract are unchanged (#6559).

## Core 1.28.0 included

- A backpressured anonymous `DONTWAIT` SEND returns `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN` without reserving a completion slot or registering a WRITABLE wait token (#6637). Public API and ABI are unchanged.
