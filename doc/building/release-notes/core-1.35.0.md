[English](./core-1.35.0.md) | [한국어](./core-1.35.0.ko.md)

# libzlink 1.35.0 release notes

This release fixes large multipart messages that the receiver never got, and corrects receiving, disconnect reasons and reconnecting when a connection ends. One public enum value is new; the existing API and ABI are unchanged, and 1.35.0 can connect to earlier 1.34 versions.

## Added

- `zlink_disconnect_reason_t` has the new value `ZLINK_DISCONNECT_REASON_MESSAGE_TOO_LARGE` (`6`). The monitor's `DISCONNECTED` event reports it when Core ends a ready ZMP connection because a received message exceeded a size limit (#1016).

## Fixed

- When the parts before the last one already exceeded the receive HWM, the byte limit of a queue, the sender got success but the receiver did not receive that message or the later ones on that connection. The receiving side now follows the same rule as the sending side: once every earlier message has been received, it receives that message to the end. The 1.34.5 release notes listed this as a known issue (#1016).
- When a ready ZMP connection ended in the middle of a frame or because of a malformed frame, `DISCONNECTED` reported `ZLINK_DISCONNECT_REASON_HANDSHAKE_FAILED` and the connecting side could stop reconnecting. It now reports `ZLINK_DISCONNECT_REASON_TRANSPORT_ERROR`, and the connecting side reconnects according to `ZLINK_OPT_RECONNECT_IVL` (#1222).
- When a connection that a ROUTER had initiated with `ZLINK_OPT_RECONNECT_IVL` set to 0 or -1 ended, messages it had already received could be lost. They can now be received until another connection is selected for the same routing ID (ROUTER specification §10.1, #1315).
- On Linux and macOS, a child process that the application starts with `fork` and `exec` no longer inherits the sockets of Core and the UDP client library. Before, the port could stay in use while the child was running, and binding it again could fail with `EADDRINUSE`. On macOS the setting is applied right after the socket is created, so a `fork` from another thread in between can still inherit it. The UDP client library on Windows no longer lets child processes inherit its socket handles either (#1001, #1225).

## Changed behavior

- **One message now has a size limit.** It applies even when `ZLINK_OPT_MAXMSGSIZE` is unlimited. The limit is the receiver's payload limit plus 1 MiB, and it also counts the fixed cost of each part. The payload limit is `ZLINK_OPT_MAXMSGSIZE`, or 4,294,967,295 bytes when that option is unlimited. Sending one peer a message above the limit that the sender knows ends with `ZLINK_SUBMIT_INVALID_ARGUMENT` and `EMSGSIZE`, and the connection stays up. If the receiver finds a message above the limit, it ends that connection (#1016).
- When several threads use one socket at the same time, a waiting call rechecks the socket briefly before it yields, which can reduce the wait under brief contention (#1902).

## Compatibility

- One public enum value is new. Code that handles every disconnect reason by name should add `ZLINK_DISCONNECT_REASON_MESSAGE_TOO_LARGE`.
- Code that recognized a malformed frame by `ZLINK_DISCONNECT_REASON_HANDSHAKE_FAILED` should also check for `ZLINK_DISCONNECT_REASON_TRANSPORT_ERROR`. Transport failures and timeouts report the same value, so it does not identify a malformed frame by itself.
- Existing enum values and functions are unchanged; linker SOVERSION remains 0.
