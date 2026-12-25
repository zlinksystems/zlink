[English](./bindings-rust-1.34.1.md) | [한국어](./bindings-rust-1.34.1.ko.md)

# ZLink Rust binding 1.34.1 release notes

Uses Core 1.34.1. The previous release is 1.34.0.

## Fixed (Core 1.34.1)

- When a message with several parts was sent while earlier messages were still queued, and its total was larger than the send HWM (the byte limit of a queue), the send or reply could stay blocked even after the peer had read all the earlier messages. It no longer does (#56).
- When a message with several parts arrived while earlier messages were still unread, and its total was larger than the receive HWM, neither it nor the later messages were received, even after all the earlier messages had been read. Now they are. With PUB/SUB this also happened when the body was one part (#56).

## Changed behavior

No public declarations were removed and no signatures changed.

- **A request that waits for its peer to make room is cancelled when you drop both `admitted` and `reply`, and it is then not sent.** Before, dropping `admitted` alone cancelled it, and `reply` ended with `Terminated` (#56).
- When you drop only `admitted`, `reply` carries on with the submission. Keep awaiting `reply` for the request to be sent.
- When you drop only `reply`, `admitted` carries on with the submission as before, and the reply is discarded.

## Known issues

- When the parts before the last one already exceed the receive HWM, the send succeeds but the receiver does not receive the message, and later messages on that connection are blocked too. Send the data as one part, or raise the receive HWM.
- This package does not contain Core. Download [Core 1.34.1](https://github.com/zlinksystems/zlink/releases/tag/core%2Fv1.34.1) and point to its `lib` folder, which has `libzlink.so`: with `ZLINK_RUST_NATIVE_DIR` when you build, and with `LD_LIBRARY_PATH` when you run.
- It does not compile on Windows. Neither do 1.32.0 to 1.34.0 (#963).

See the [Core 1.34.1 release notes](./core-1.34.1.md) for the sizes that are affected.
