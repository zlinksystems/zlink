[English](./bindings-java-1.28.0.md) | [한국어](./bindings-java-1.28.0.ko.md)

# ZLink Java binding 1.28.0 release notes

Uses Core 1.28.0.

## Changes

- Removed the send call reservation gate. The exception type for multipart send on a closed socket is unchanged (#6620).

## Core 1.28.0 included

- A backpressured anonymous `DONTWAIT` SEND returns `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN` without reserving a completion slot or registering a WRITABLE wait token (#6637). Public API and ABI are unchanged.
