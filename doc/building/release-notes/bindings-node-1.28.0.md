[English](./bindings-node-1.28.0.md) | [한국어](./bindings-node-1.28.0.ko.md)

# ZLink Node.js binding 1.28.0 release notes

Uses Core 1.28.0.

## Changes

- No Node.js binding source changes since 1.27.0.

## Core 1.28.0 included

- A backpressured anonymous `DONTWAIT` SEND returns `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN` without reserving a completion slot or registering a WRITABLE wait token (#6637). Public API and ABI are unchanged.
