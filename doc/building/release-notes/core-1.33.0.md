[English](./core-1.33.0.md) | [한국어](./core-1.33.0.ko.md)

# libzlink 1.33.0 release notes

We recommend this version for every process that answers requests with a ROUTER. It is 1.32.0 plus this fix only.

## Fixed

- **A late reply could become the result of a different request.** Before, a late reply could go to another connection that used the same routing ID, and a different request waiting there could receive it as its own result. `zlink_reply()` now sends a reply only over the connection pair that carried its REQUEST (#56).
- After a reply ends with `ZLINK_SUBMIT_BACKPRESSURED`, `ZLINK_POLLOUT` follows the connection pair that the reply waits for. Before, it followed the connection currently selected for the routing ID. It also rises when that pair ends (#56).

## Which side to upgrade

**The replying side.** Upgrade the process whose ROUTER calls `zlink_reply()`. Upgrading only the requesting side does not fix it. The wire format is unchanged.

## Changed behavior

- A reply token ends together with the connection pair that carried its REQUEST. An earlier token cannot answer after the peer reconnects.
- A reply after the pair ended returns `ZLINK_SUBMIT_NOT_FOUND`; if the pair is ending, or ends during the submission, it returns `ZLINK_SUBMIT_NOT_CONNECTED`. Submitting again does not succeed in either case.
- Such a reply used to wait up to `SNDTIMEO` for the peer to reconnect. It now returns at once, so a reply that used to end with `ZLINK_SUBMIT_BACKPRESSURED` at that limit ends with one of the two results above.
- **You may see more failed replies than before.** A reply sent after the peer had reconnected used to end with `ZLINK_SUBMIT_OK` without reaching the original request. Such a reply now fails.

## Compatibility

There are no public API or ABI changes; linker SOVERSION remains 0.
