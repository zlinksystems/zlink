[English](./bindings-python-1.32.0.md) | [한국어](./bindings-python-1.32.0.ko.md)

# ZLink Python binding 1.32.0 release notes

Uses Core 1.32.0. The previous release was 1.30.0.

## New features

- Added `recv_batch(max_records)` and `send_batch(records)` along with result types `RecvBatchResult` and `SendBatchResult` (#13). Supported on PAIR, DEALER, ROUTER, and STREAM.

## Behavior changes

No public declarations were removed and no signatures changed.

## Bug fixes

- Fixed reply ownership detection (#438).
- Fixed overlapping resubmission (#422).
- Fixed error preservation for STREAM packets (#391).

## Performance

- Reduced allocations, locks, and native calls on send, receive, and request/reply paths.
- See [2026-12-19 measurement results](https://zlink-docs.zlink.systems/perf/bindings/2026-12-19/). Those values compare against C, not against previous binding versions.

## Core 1.31.0 and 1.32.0 changes included

- Writable notifications are still delivered after a timed-out reply (#425).
- Multi-part replies that hit the queue limit wait for space instead of failing with an error (#450).
- Timers are no longer starved under busy sockets (#29).
- Fixed a possible hang when closing a STREAM WebSocket on macOS Intel (#29, known issue from the Core 1.31.0 release notes).

## Known issues

- When connecting ROUTER sockets to each other, the queue limit is larger than planned for about the first 3 seconds (#495).
- A server that sends received messages back out can use more peak memory than the same server on libzmq. Values are on the [2026-12-19 measurement results](https://zlink-docs.zlink.systems/perf/bindings/2026-12-19/) page (#497).
