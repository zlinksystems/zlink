[English](./core-1.34.2.md) | [한국어](./core-1.34.2.ko.md)

# libzlink 1.34.2 release notes

This release fixes defects that could end a process that uses a ROUTER while connections were ending. **We recommend it to every application that uses a ROUTER, and to every Framework application.** The public API is unchanged, and 1.34.2 can connect to earlier 1.34 versions.

## Fixed

**ROUTER**

- A ROUTER no longer stops the process with `Assertion failed: ok (socket_base_routing.cpp)` (#1069).
- Closing a ROUTER no longer stops the process with `Assertion failed: _pipes.empty () (fq.cpp)`, and a ROUTER no longer uses the memory of a connection that already ended. That could also end the process with a memory error (#1069).

Both fixes take effect in the process that uses 1.34.2. Update the side that binds the ROUTER first.

**STREAM**

- `zlink_send_rid()` that starts after the monitor delivered `DISCONNECTED` for a connection returns `ZLINK_SUBMIT_NOT_CONNECTED`. Before, it could return `ZLINK_SUBMIT_OK`, and the message was lost (#908).
- A connection that Core ends because of an invalid STREAM packet reports `DISCONNECTED` once. It could report it twice (#908).

**Monitor**

- A connection that ends right after it was accepted no longer stays in the ready count of `CONNECTION_READY` (#908).

**IPC (Linux and macOS)**

- Processes that bind `ipc://*` for the first time in one working directory at the same moment all succeed when `TMPDIR`, `TEMPDIR` and `TMP` are unset. Before, one of them could fail with `EEXIST` (#1024).

**CMake package (Windows)**

- An application that maps its configurations to one value (`CMAKE_MAP_IMPORTED_CONFIG_DEBUG=Release`) and copies `$<TARGET_RUNTIME_DLLS>` configures again. Since 1.34.0, CMake stopped because the two OpenSSL DLLs had no location for that configuration (#958).

## Known issues

- When the parts before the last one already exceed the receive HWM, the byte limit of a queue, the sender gets success but the receiver does not receive that message or the later ones on that connection. Earlier versions do the same. Send the data as one part, or raise `ZLINK_OPT_RCVHWM` on the receiver.

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
