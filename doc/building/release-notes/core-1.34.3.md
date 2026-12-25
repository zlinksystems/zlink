[English](./core-1.34.3.md) | [한국어](./core-1.34.3.ko.md)

# libzlink 1.34.3 release notes

This release updates connection close ordering, wait/disconnect handling, inproc lifecycle handling, Windows signaler notification draining, and PUB/SUB receive performance. **Check the two result-code changes below when updating.** The public API and ABI are unchanged, and 1.34.3 can connect to earlier 1.34 versions.

## Behavior and result-code changes to check

- A waiting `zlink_request()` ends with `ZLINK_SUBMIT_NOT_FOUND` as soon as another thread removes its target with `zlink_disconnect_rid()` or `zlink_disconnect()`, like a waiting send. Before, it could wait until `ZLINK_OPT_SNDTIMEO` passed or end with `ZLINK_SUBMIT_NOT_CONNECTED` (#56).
- A STREAM send with `ZLINK_SEND_FLAGS_NONE` to a RID whose connection is gone returns `ZLINK_SUBMIT_NOT_CONNECTED` at once. Before, it waited for the whole `SNDTIMEO` and returned `ZLINK_SUBMIT_BACKPRESSURED`. A STREAM reconnect uses a new RID, so the wait could never succeed (#1023).

## Changed

**SUB / ZMP decoder**

- A SUB socket copies large messages less. In our benchmark, PUB/SUB over TCP received 65,536-byte messages 2.4 times as fast as before (#56).
- A SUB socket now receives a multipart publication in one receive turn, and the ZMP decoder continues reading into the unused tail of a read buffer still held by received messages; holding a small number of received messages for a long time can therefore retain more memory per held message.

**Connection close order**

- The order in which Core closes a tcp, tls, ws, wss or ipc connection has changed. Core ends its sending side first and keeps the socket until the peer closes it too, throwing away what still arrives. Of the two connections between two ROUTER sockets, the one that carries the replies ends first. Core waits for the peer for the rest of the `ZLINK_OPT_LINGER` period and never longer than one second; with `ZLINK_OPT_LINGER` -1 it waits for up to one second, and with 0 it closes the connection at once, as before. `zlink_ctx_term()` includes this wait, so it can take up to one second longer. If the peer does not receive the last messages within that time, they can be lost. A connection whose handshake is not complete is closed at once, as before. `zlink_close()` and `zlink_disconnect_rid()` do not wait (#740).

## Fixed

**Wait, send, request, and disconnect**

- Blocking `zlink_publish()` with `ZLINK_PUB_OPT_NODROP`, and blocking `zlink_send()`, `zlink_send_rid()`, `zlink_request()`, and `zlink_reply()` now wake and release their own credit waits cleanly (#1062).
- Improved DEALER and PAIR blocking send and request handling when endpoints are disconnected (#1032).
- Improved DEALER waiting send and request handling when endpoints change (#1033).
- A `zlink_request()` that waits for its peer to make room sleeps. Before, it could use a full CPU core until room came or `ZLINK_OPT_SNDTIMEO` passed, when no poller received the socket's completions. When the time is up it tries once more, like `zlink_reply()` (#56).
- In a context with `ZLINK_IO_THREADS` 0, a waiting `zlink_send_rid()` ends as soon as another thread disconnects its peer with `zlink_disconnect_rid()`. Before, it ended after `ZLINK_OPT_SNDTIMEO` (#56).

**Monitor and reconnect**

- `CONNECTION_READY` now reports changes to the ready connection count in order (#1034).
- Reconnecting after a connection has ended is fixed for DEALER and ROUTER (#56).

**inproc and process lifetime**

- Fixed inproc socket lifecycle handling (#1142).
- One thread owns each end of an inproc connection until it ends, also while sockets and the context close (#1028).
- Library state that other threads can use stays valid until the process ends (#1060).

**Windows**

- Fixed Windows signaler notification draining (#1186).

## Known issues

- When the parts before the last one already exceed the receive HWM, the byte limit of a queue, the sender gets success but the receiver does not receive that message or the later ones on that connection. Earlier versions do the same. Send the data as one part, or raise `ZLINK_OPT_RCVHWM` on the receiver.

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
