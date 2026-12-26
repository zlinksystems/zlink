[English](./bindings-python-1.34.4.md) | [한국어](./bindings-python-1.34.4.ko.md)

# ZLink Python binding 1.34.4 release notes

Uses Core 1.34.4. The previous release is 1.34.3. Only Core changed; the binding's own code is the same.

## Core 1.34.4

- Corrected how a connection announces its peer weight (#1311).
- Updated `ROUTER`–`ROUTER` count `2` connection close receive ordering and the ZMP §4.1 and `zlink_close` specifications (#1346, #1301).

The [Core 1.34.4 release notes](./core-1.34.4.md) have the full details.

## Known issues

- When the parts before the last one already exceed the receive HWM, the send succeeds but the receiver does not receive the message, and later messages on that connection are blocked too. Send the data as one part, or raise the receive HWM.
- The only published wheel is for CPython 3.11 on linux-x64. There is no file for Windows.
