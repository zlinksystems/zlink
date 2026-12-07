[English](./bindings-cpp-1.28.0.md) | [한국어](./bindings-cpp-1.28.0.ko.md)

# ZLink C++ binding 1.28.0 release notes

Uses Core 1.28.0.

## Changes

- Removed the send call reservation gate; Core now makes the close race decision in one place (#6627).

## Core 1.28.0 included

- A backpressured anonymous `DONTWAIT` SEND returns `ZLINK_SUBMIT_BACKPRESSURED`/`EAGAIN` without reserving a completion slot or registering a WRITABLE wait token (#6637). Public API and ABI are unchanged.
