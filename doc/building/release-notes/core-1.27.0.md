[English](./core-1.27.0.md) | [한국어](./core-1.27.0.ko.md)

# libzlink 1.27.0 release notes

## Changes

- Reduced redundant wakeups: the request completion owner is woken only when the completion queue goes from empty to non-empty (#3560).
- `getsockopt` reports the required option size when the supplied buffer is too small.
- Readiness queries on a registered poller no longer make a concurrent socket close fail with `BUSY` (#5402, #5514).
- Fixed a missed wakeup of an empty request pipe reader after public API submission (#4724, #5027).
- A connection that closes now flushes an already accepted final frame before the engine is closed (#4889, #4984).
- A failure to create the signaler's temporary directory is reported instead of being dropped (#4891, #4981).

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
