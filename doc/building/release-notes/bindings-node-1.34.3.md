[English](./bindings-node-1.34.3.md) | [한국어](./bindings-node-1.34.3.ko.md)

# ZLink Node.js binding 1.34.3 release notes

Uses Core 1.34.3. The previous release is 1.34.2. **Check the two Core 1.34.3 result-code changes below when updating.**

## Fixed and changed (Node.js binding)

- Addon handles and contexts are now cleaned up on Worker exit (#1173, #56).
- Waiting request submissions carry an internal withdrawal function used by the Framework to withdraw a request that has not yet been sent. No public type or package export changed (#56).
- The published 1.34.3 package was built from commit `c0d34b61cd5`, whose `bindings/` tree is identical to tag `node/v1.34.3` (`448a5f837fd`).

## Behavior and result-code changes (Core 1.34.3)

- A waiting `zlink_request()` ends with `ZLINK_SUBMIT_NOT_FOUND` as soon as another thread removes its target with `zlink_disconnect_rid()` or `zlink_disconnect()`. Before, it could wait until `ZLINK_OPT_SNDTIMEO` passed or end with `ZLINK_SUBMIT_NOT_CONNECTED` (#56).
- A STREAM send with `ZLINK_SEND_FLAGS_NONE` to a RID whose connection is gone returns `ZLINK_SUBMIT_NOT_CONNECTED` immediately instead of waiting for `SNDTIMEO` and returning `ZLINK_SUBMIT_BACKPRESSURED` (#1023).

The [Core 1.34.3 release notes](./core-1.34.3.md) have the full list, including connection close order, wait/disconnect handling, inproc lifecycle, Windows signaler notification draining, and PUB/SUB receive performance updates.

## Known issues

- When the parts before the last one already exceed the receive HWM, the send succeeds but the receiver does not receive the message, and later messages on that connection are blocked too. Send the data as one part, or raise the receive HWM.
