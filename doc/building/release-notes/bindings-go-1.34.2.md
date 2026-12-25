[English](./bindings-go-1.34.2.md) | [한국어](./bindings-go-1.34.2.ko.md)

# ZLink Go binding 1.34.2 release notes

Uses Core 1.34.2. The previous release is 1.34.1. Only Core changed; the binding's own code is the same. **We recommend this release to every application that uses a ROUTER.**

## Fixed (Core 1.34.2)

- A ROUTER could stop the process with an assertion or a memory error while connections were ending. It no longer does (#1069).
- A STREAM send that starts after the monitor reported the disconnection no longer succeeds and loses the message; it reports that the peer is not connected (#908).

The [Core 1.34.2 release notes](./core-1.34.2.md) have the full list.

## Known issues

- When the parts before the last one already exceed the receive HWM, the send succeeds but the receiver does not receive the message, and later messages on that connection are blocked too. Send the data as one part, or raise the receive HWM.
- This package contains Core for linux-x64 only.
