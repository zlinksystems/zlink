[English](./core-1.31.0.md) | [한국어](./core-1.31.0.ko.md)

# libzlink 1.31.0 release notes

## Changes

- STREAM unreliable delivery now uses the shared per-connection unreliable queue on TCP, TLS, WebSocket, secure WebSocket, and IPC routes, alongside UDP (#38, #6860, #6861).
- Sending no longer calls `getpid()` for every send. A fork generation counter identifies inherited runtime objects in a child process (#25).
- Reuse closed large message bodies by size class on the owning thread (#25).
- STREAM monitor readiness reports one `CONNECTION_READY` edge per INPROC peer and publishes the correct count through disconnect (#30).
- Keep blocking receive wakeups live across command drains and acknowledge only readable Core Poller primaries (#14, #6848).
- Wake byte-credit waiters when a refused record fits again, including below the low-water mark (#110).
- Stop reading a STREAM byte stream while the session pipe refuses writes, preserving receive backpressure (#85).
- Make decoder admission a single decision, including the empty-pipe exception (#171).
- Restore `POLLOUT` after a backpressured raw REPLY's routing ID recovers (#102).
- Keep accepted ROUTER sessions progressing through READY, including probe and close/termination paths (#57, #5306).

## Known issues

- macOS Intel (x86_64): STREAM WebSocket shutdown during drain can hang (since 1.30.0). `test_stream_packet_progress` is skipped on the macOS x86_64 release runner until the fix (#29); Linux x64 and ARM64 run it.

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
