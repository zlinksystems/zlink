[English](./bindings-rust-1.34.0.md) | [한국어](./bindings-rust-1.34.0.ko.md)

# ZLink Rust binding 1.34.0 release notes

Uses Core 1.34.0. The previous release is 1.33.0. Only Core changed; the binding's own code is the same.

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

- This package does not contain Core. Download [Core 1.34.0](https://github.com/zlinksystems/zlink/releases/tag/core%2Fv1.34.0) and point to its `lib` folder, which has `libzlink.so`: with `ZLINK_RUST_NATIVE_DIR` when you build, and with `LD_LIBRARY_PATH` when you run.
- It does not compile on Windows. Neither do 1.32.0 and 1.33.0 (#963).

See the [Core 1.34.0 release notes](./core-1.34.0.md) for the full list.
