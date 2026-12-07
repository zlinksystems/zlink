[English](./bindings-python-1.29.0.md) | [한국어](./bindings-python-1.29.0.ko.md)

# ZLink Python binding 1.29.0 release notes

Uses Core 1.29.0.

## Changes

- No Python binding source changes since 1.28.0.

## Core 1.29.0 included

- When `zlink_close` races `zlink_request` or a ROUTER `zlink_reply` on the same socket, the outcome is now one of the two the socket spec defines: if the call is admitted first, `zlink_close` returns `ZLINK_CLOSE_BUSY` (`EBUSY`); if close is accepted first, the call returns `ZLINK_SUBMIT_TERMINATED` with `ESHUTDOWN`. Before, a racing reply could return `ZLINK_SUBMIT_NOT_FOUND`/`ENOENT` and a racing request could return `ZLINK_SUBMIT_OK` with completion id 0. ROUTER request-reply control calls take the same admission first (#6716).
