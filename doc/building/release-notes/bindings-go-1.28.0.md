[English](./bindings-go-1.28.0.md) | [한국어](./bindings-go-1.28.0.ko.md)

# ZLink Go binding 1.28.0 release notes

Uses Core 1.28.0.

## Changes

- Reduced cgo call round trips for PUBSUB receive, improving performance without changing the public API (#6622).

## Core 1.28.0 included

- A backpressured anonymous `DONTWAIT` SEND returns `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN` without reserving a completion slot or registering a WRITABLE wait token (#6637). Public API and ABI are unchanged.
