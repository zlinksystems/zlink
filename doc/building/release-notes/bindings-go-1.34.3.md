[English](./bindings-go-1.34.3.md) | [한국어](./bindings-go-1.34.3.ko.md)

# ZLink Go binding 1.34.3 release notes

Uses Core 1.34.3. The previous release is 1.34.2. The binding's own code is unchanged; documentation was clarified and Core was updated. **Check the two Core 1.34.3 result-code changes below when updating.**

## Documentation (Go binding)

- Clarified that cancelling a wait context ends only that wait and does not promise delivery, since resubmission can continue and still end in a final error.

## Behavior and result-code changes (Core 1.34.3)

- A waiting `zlink_request()` ends with `ZLINK_SUBMIT_NOT_FOUND` as soon as another thread removes its target with `zlink_disconnect_rid()` or `zlink_disconnect()`. Before, it could wait until `ZLINK_OPT_SNDTIMEO` passed or end with `ZLINK_SUBMIT_NOT_CONNECTED` (#56).
- A STREAM send with `ZLINK_SEND_FLAGS_NONE` to a RID whose connection is gone returns `ZLINK_SUBMIT_NOT_CONNECTED` immediately instead of waiting for `SNDTIMEO` and returning `ZLINK_SUBMIT_BACKPRESSURED` (#1023).

The [Core 1.34.3 release notes](./core-1.34.3.md) have the full list, including connection close order, wait/disconnect handling, inproc lifecycle, Windows signaler notification draining, and PUB/SUB receive performance updates.

## Known issues

- When the parts before the last one already exceed the receive HWM, the send succeeds but the receiver does not receive the message, and later messages on that connection are blocked too. Send the data as one part, or raise the receive HWM.
- This package contains Core for linux-x64 only.
