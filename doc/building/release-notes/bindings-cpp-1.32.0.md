[English](./bindings-cpp-1.32.0.md) | [한국어](./bindings-cpp-1.32.0.ko.md)

# ZLink C++ binding 1.32.0 release notes

Uses Core 1.32.0. The previous release was 1.30.1.

## Behavior changes

No public declarations were removed and no signatures changed. The items below keep the same signature but change behavior.

- Awaiting an asynchronous result that was already consumed throws `std::logic_error`.
- STREAM unreliable send: non-UDP connections (TCP, TLS, WS, WSS, IPC, and INPROC) also use the Core unreliable queue. Bodies are limited to 890 B, and a newer message arriving before write may drop the earlier one.

## Bug fixes

- Fixed completion waiter and overlapping wait bugs (#440, #445).
- Fixed overlapping calls while closing a poller (#419).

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
- STREAM send is 11.6% slower than the development build immediately before #440 (internal measurement). There is no comparison against 1.30.1.
