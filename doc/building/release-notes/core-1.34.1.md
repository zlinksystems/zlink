[English](./core-1.34.1.md) | [한국어](./core-1.34.1.ko.md)

# libzlink 1.34.1 release notes

This release fixes two defects that could block a message with several parts forever when it was larger than the HWM, the byte limit of a queue. The public API is unchanged, and 1.34.1 and 1.34.0 can connect to each other.

## Fixed

**Sending**

- When a message with several parts was sent while earlier messages were still queued, and its total was larger than the send HWM, the send or `zlink_reply()` could stay blocked even after the peer had read all the earlier messages. Later messages on that connection were blocked too. Now it is sent once all the earlier messages are gone (#56).

**Receiving**

- When a message with several parts arrived while earlier messages were still unread, and its total was larger than the receive HWM, neither it nor the later messages on that connection were received, even after all the earlier messages had been read. Now it is received up to its last part once all the earlier messages have been read (#56).
- With PUB/SUB this also happened when the body was one part, because the topic is a part of its own.

As before, only one message in each direction of a connection can exceed the HWM. The sending fix takes effect where the sender uses 1.34.1, and the receiving fix where the receiver does.

## Which sizes are affected

Core sets the HWM automatically unless you set it. With the default setting (Balanced), the maximum for one connection is 1 MiB in each direction, and 2 MiB in the direction in which a SUB or XSUB receives. It shrinks to as little as 64 KiB with more connections or less available memory. For STREAM it is between 64 KiB and 128 KiB. A small fixed cost per part is added to the size.

## Known issues

- When the parts before the last one already exceed the receive HWM, the sender gets success but the receiver does not receive that message or the later ones on that connection. Earlier versions do the same. Send the data as one part, or raise `ZLINK_OPT_RCVHWM` on the receiver.

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
