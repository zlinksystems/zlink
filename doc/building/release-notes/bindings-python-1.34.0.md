[English](./bindings-python-1.34.0.md) | [한국어](./bindings-python-1.34.0.ko.md)

# ZLink Python binding 1.34.0 release notes

Uses Core 1.34.0. The previous release is 1.33.0.

## Fixed (binding)

- The extension module and `ctypes` no longer use two different copies of `libzlink` in one process. Both use the extension's copy, and an `OSError` reports a `ZLINK_LIBRARY_PATH` that points to another one (#56).

## Fixed (Core 1.34.0)

- A ROUTER that disconnects from another ROUTER and connects to it again right away no longer stays disconnected in rare cases (#772).
- A socket can be closed while a request or reply waits for its peer to make room. A blocked send no longer misses a close or new room either (#56).
- On Windows, child processes no longer inherit sockets, which could keep a shutdown from finishing (#790).
- The TCP keepalive options work on macOS arm64. Since 1.31.0 they returned success but did nothing (#799).
- When ROUTER sockets connect to each other, the planned queue limit applies from the start. Before, it was larger for about the first 3 seconds (#495).

## Behavior changes

No public declarations were removed and no signatures changed.

- When the handshake with a peer fails, the socket keeps retrying at the reconnect interval until you disconnect it. Before, it stopped after the first protocol error (#772).
- A DEALER or ROUTER announces its initial weight when it connects. It still connects to peers up to 1.33 (#521).

## Known issues

- The only published wheel is for CPython 3.11 on linux-x64. There is no file for Windows.

See the [Core 1.34.0 release notes](./core-1.34.0.md) for the full list.
