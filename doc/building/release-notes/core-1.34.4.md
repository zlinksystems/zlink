[English](./core-1.34.4.md) | [한국어](./core-1.34.4.ko.md)

# libzlink 1.34.4 release notes

This release corrects peer weight announcements on connections and refines `ROUTER`–`ROUTER` count `2` connection close receive ordering and specifications. The public API and ABI are unchanged, and 1.34.4 can connect to earlier 1.34 versions.

## Fixed

- Corrected how a connection announces its peer weight (#1311).
- Updated `ROUTER`–`ROUTER` count `2` connection close receive ordering so a receiver that observes a clean EOF on the Completion connection first closes Completion and continues receiving on the Application connection until its own EOF or the one-second network drain limit, and updated the ZMP §4.1 and `zlink_close` specifications to document the rule (#1346, #1301).

## Known issues

- When the parts before the last one already exceed the receive HWM, the byte limit of a queue, the sender gets success but the receiver does not receive that message or the later ones on that connection. Earlier versions do the same. Send the data as one part, or raise `ZLINK_OPT_RCVHWM` on the receiver.

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
