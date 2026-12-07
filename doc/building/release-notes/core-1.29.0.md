[English](./core-1.29.0.md) | [한국어](./core-1.29.0.ko.md)

# libzlink 1.29.0 release notes

## Changes

- When `zlink_close` races `zlink_request` or a ROUTER `zlink_reply` on the same socket, the outcome is now one of the two the socket spec defines: if the call is admitted first, `zlink_close` returns `ZLINK_CLOSE_BUSY` (`EBUSY`); if close is accepted first, the call returns `ZLINK_SUBMIT_TERMINATED` with `ESHUTDOWN`. Before, a racing reply could return `ZLINK_SUBMIT_NOT_FOUND`/`ENOENT` and a racing request could return `ZLINK_SUBMIT_OK` with completion id 0. ROUTER request-reply control calls take the same admission first (#6716).
- `zlink_proxy` now returns an error result with `errno` set to `ESHUTDOWN` when its frontend or backend socket is closed. Before, it kept running, and with both sockets closed it spun in a busy loop (#6720).

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
