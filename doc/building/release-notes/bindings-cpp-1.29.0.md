[English](./bindings-cpp-1.29.0.md) | [한국어](./bindings-cpp-1.29.0.ko.md)

# ZLink C++ binding 1.29.0 release notes

Uses Core 1.29.0.

## Changes

- Send, request, publish and reply read the native handle once and no longer take a per-call send reservation; Core decides the close race in one place (#6627).

## Core 1.29.0 included

- When `zlink_close` races `zlink_request` or a ROUTER `zlink_reply` on the same socket, the outcome is now one of the two the socket spec defines: if the call is admitted first, `zlink_close` returns `ZLINK_CLOSE_BUSY` (`EBUSY`); if close is accepted first, the call returns `ZLINK_SUBMIT_TERMINATED` with `ESHUTDOWN`. Before, a racing reply could return `ZLINK_SUBMIT_NOT_FOUND`/`ENOENT` and a racing request could return `ZLINK_SUBMIT_OK` with completion id 0. ROUTER request-reply control calls take the same admission first (#6716).
