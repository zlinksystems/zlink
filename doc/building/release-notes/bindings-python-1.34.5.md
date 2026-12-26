[English](./bindings-python-1.34.5.md) | [한국어](./bindings-python-1.34.5.ko.md)

# ZLink Python binding 1.34.5 release notes

Uses Core 1.34.5. The previous release is 1.34.4. Only Core changed; the binding's own code is the same.

## Core 1.34.5

- Fixed a problem where the last messages could fail to reach the peer when a socket closed, even though `ZLINK_OPT_LINGER` was set. The accepting side and the connecting side both follow the socket's current `ZLINK_OPT_LINGER` value (#1408).
- Fixed a problem where connecting and closing slowed down when a very large number of connections arrived, because the automatic HWM was recalculated. An insufficient budget no longer causes a full recalculation for each connection (#1407, #1414).

The [Core 1.34.5 release notes](./core-1.34.5.md) have the full details.

## Known issues

- When the parts before the last one already exceed the receive HWM, the send succeeds but the receiver does not receive the message, and later messages on that connection are blocked too. Send the data as one part, or raise the receive HWM.
- The only published wheel is for CPython 3.11 on linux-x64. There is no file for Windows.
