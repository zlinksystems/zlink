[English](./core-1.34.0.md) | [한국어](./core-1.34.0.ko.md)

# libzlink 1.34.0 release notes

This release fixes defects in connecting, shutting down and replying. The public API is unchanged, and 1.34.0 and 1.33.0 can connect to each other.

## Fixed

**Connections**

- A ROUTER that disconnects from another ROUTER and connects to it again right away no longer stays disconnected in rare cases (#772).
- The reconnect interval grows up to `ZLINK_OPT_RECONNECT_IVL_MAX` also when the peer accepts the connection but the handshake fails. Before, it did not grow (#772).
- Closing a socket while it is still connecting, or ending an inproc connection, could use freed memory. It no longer does (#56).
- With inproc, connecting before binding keeps the HWM set on the connecting socket (#56).

**Shutdown**

- `zlink_close()` succeeds while a `zlink_reply()` or `zlink_request()` on another thread waits for its peer to make room. Before, it failed with `ZLINK_CLOSE_BUSY`. The waiting call ends with `ZLINK_SUBMIT_TERMINATED` (#56).
- On Windows, child processes no longer inherit the sockets that Core opens. Before, a closed port could keep listening, and `zlink_ctx_term()` could wait until the child ended (#790).

**Sending and receiving**

- A blocked send, request or reply no longer misses a close or new room that arrives just before it goes to sleep. It could then wait until `ZLINK_OPT_SNDTIMEO`, or forever with -1 (#56).
- `zlink_reply()` no longer ends with `ZLINK_SUBMIT_BACKPRESSURED` before `ZLINK_OPT_SNDTIMEO` has passed (#803).
- A ROUTER or DEALER that already received the first part of a complete record returns the whole record even when its connection ends during the call (#56).

**Monitor**

- `remote_addr` on the connecting side stays the endpoint given to `zlink_connect()` after a reconnect. Before, a host name could turn into an IP address (#56).
- The count of oversized messages accepted into an empty queue includes those of network connections (#56).

**Packages**

- The TCP keepalive options and `ZLINK_OPT_BINDTODEVICE` work in the macOS arm64 package. Since 1.31.0 the keepalive options returned success but did nothing, and `ZLINK_OPT_BINDTODEVICE` was refused with `ENOTSUP` (#799).
- The CMake package on Windows also lists the two OpenSSL DLLs that `zlink.dll` loads. An application that copies `$<TARGET_RUNTIME_DLLS>` starts on a machine without OpenSSL (#849).
- `libzlink_udp_client.dylib` on macOS uses an `@rpath` name, like `libzlink` (#849).

## Changed behavior

- **A DEALER or ROUTER announces its initial weight when it connects.** A new connection is selected in that proportion from the start. When the weight is not 100, `PEER_WEIGHT_CHANGED` arrives once as the connection is made. Peers up to 1.33.0 ignore the value and use the weight that arrives later, as before (#521).
- A `DONTWAIT` request on a DEALER skips a peer that is paused or has no room and goes to one that accepts it. It is blocked only when no peer accepts it (#56).
- **Core keeps retrying after a protocol error.** Before, a ROUTER or DEALER gave up on the endpoint after the first one. Now it retries at the reconnect interval until you disconnect the endpoint. A peer that never matches therefore keeps producing connections and events on both sides. Disconnect an endpoint you no longer need with `zlink_disconnect()`, and lengthen the interval with `ZLINK_OPT_RECONNECT_IVL_MAX`.
- A `zlink_reply()` whose time is up tries once more before it fails.
- A record with several parts is admitted, counted and read once per record instead of once per part (#56).

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0. READY carries the initial weight in addition, which older versions ignore. The reply routing fix of 1.33.0 (#56) is included.
