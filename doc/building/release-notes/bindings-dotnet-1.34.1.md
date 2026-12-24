[English](./bindings-dotnet-1.34.1.md) | [한국어](./bindings-dotnet-1.34.1.ko.md)

# ZLink .NET binding 1.34.1 release notes

Uses Core 1.34.1. The previous release is 1.34.0. Only Core changed; the binding's own code is the same.

## Fixed (Core 1.34.1)

- When a message with several parts was sent while earlier messages were still queued, and its total was larger than the send HWM (the byte limit of a queue), the send or reply could stay blocked even after the peer had read all the earlier messages. It no longer does (#56).
- When a message with several parts arrived while earlier messages were still unread, and its total was larger than the receive HWM, neither it nor the later messages were received, even after all the earlier messages had been read. Now they are. With PUB/SUB this also happened when the body was one part (#56).

## Known issues

- When the parts before the last one already exceed the receive HWM, the send succeeds but the receiver does not receive the message, and later messages on that connection are blocked too. Send the data as one part, or raise the receive HWM.
- This package contains Core for linux-x64 and win-x64 only. The other supported platforms are not included yet (#794).

See the [Core 1.34.1 release notes](./core-1.34.1.md) for the sizes that are affected.
