[English](./core-1.34.5.md) | [한국어](./core-1.34.5.ko.md)

# libzlink 1.34.5 release notes

This release fixes two problems: the last messages could fail to reach the peer when a socket closed, and connecting and closing slowed down when a very large number of connections arrived. The public API and ABI are unchanged, and 1.34.5 can connect to earlier 1.34 versions.

## Fixed

- When a socket closed, the last messages it had sent could fail to reach the peer even though `ZLINK_OPT_LINGER` was set. Now, when `zlink_close()` handles the remaining output, the accepting side and the connecting side both follow the socket's current `ZLINK_OPT_LINGER` value. A session whose pipe has already ended also no longer reconnects after its remaining output is handled (#1408).
- When a very large number of connections arrived, connecting and closing slowed down because the automatic HWM, which sets the byte limits of the queues, was recalculated. Now an insufficient automatic HWM budget no longer causes a full recalculation for each connection. Core gives the new connection the minimum for its role and adds it to the existing plan, and the automatic HWM specification (`06-auto-hwm`) documents this rule (#1407, #1414).

## Known issues

- When the parts before the last one already exceed the receive HWM, the byte limit of a queue, the sender gets success but the receiver does not receive that message or the later ones on that connection. Earlier versions do the same. Send the data as one part, or raise `ZLINK_OPT_RCVHWM` on the receiver.

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
