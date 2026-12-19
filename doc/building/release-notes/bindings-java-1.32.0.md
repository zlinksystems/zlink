[English](./bindings-java-1.32.0.md) | [한국어](./bindings-java-1.32.0.ko.md)

# ZLink Java binding 1.32.0 release notes

Uses Core 1.32.0. The previous release was 1.30.0.

## Behavior changes

No public declarations were removed and no signatures changed. The items below keep the same signature but change behavior.

- Continuations attached to `CompletableFuture` (such as `thenApply`) now run on a per-socket completion strand instead of the poller `wait()` thread (#247, #426). The result is still finalized when `wait()` returns. Update any code that assumes continuations run on the `wait()` thread.

  ```java
  CompletableFuture<List<Message>> reply = socket.request().message(Message.from("ping")).submit().reply().toCompletableFuture();
  CompletableFuture<Void> done = reply.thenAccept(parts -> { handle(parts); Message.closeAll(parts); });
  // Once the poller's wait() has drained this reply's completion and returned, reply.isDone() is true.
  // handle(parts) may still be running at that point. Wait for it if you need it to finish.
  done.join();
  ```

- STREAM unreliable send: non-UDP connections (TCP, TLS, WS, WSS, IPC, and INPROC) also use the Core unreliable queue. Bodies are limited to 890 B, and a newer message arriving before write may drop the earlier one.

## Bug fixes

- Made completion slot reservation allocation-safe (#441).
- Fixed handling when closing a poller that has an active wait (#247).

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
