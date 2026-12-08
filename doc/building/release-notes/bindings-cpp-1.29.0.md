[English](./bindings-cpp-1.29.0.md) | [한국어](./bindings-cpp-1.29.0.ko.md)

# ZLink C++ binding 1.29.0 release notes

Uses Core 1.29.0.

## Changes

- Send, request, publish and reply read the native handle once and no longer take a per-call send reservation; Core decides the close race in one place (#6627).

## Core 1.29.0 included

- When `zlink_close` races `zlink_request` or a ROUTER `zlink_reply` on the same socket, the outcome is now one of the two the socket spec defines: if the call is admitted first, `zlink_close` returns `ZLINK_CLOSE_BUSY` (`EBUSY`); if close is accepted first, the call returns `ZLINK_SUBMIT_TERMINATED` with `ESHUTDOWN`. Before, a racing reply could return `ZLINK_SUBMIT_NOT_FOUND`/`ENOENT` and a racing request could return `ZLINK_SUBMIT_OK` with completion id 0. ROUTER request-reply control calls take the same admission first (#6716).
- `zlink_proxy` now returns an error result with `errno` set to `ESHUTDOWN` when its frontend or backend socket is closed. Before, it kept running, and with both sockets closed it spun in a busy loop (#6720).
- After `zlink_close` is accepted, `zlink_recv` and the other receive calls return `ZLINK_RECV_INVALID_STATE` with `ESHUTDOWN`, and a receive blocked on the socket wakes up with that result. Before, a buffered record could still be returned with `OK`, a call could return `NO_DATA`/`EAGAIN` while records were buffered, and a blocked receive could stay parked. `zlink_monitor_status` for a closed source socket returns `ZLINK_CONFIG_NOT_SUPPORTED` (`ENOTSUP`) instead of `OK` or `ESHUTDOWN` (#6729).
