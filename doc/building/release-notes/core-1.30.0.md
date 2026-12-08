[English](./core-1.30.0.md) | [한국어](./core-1.30.0.ko.md)

# libzlink 1.30.0 release notes

## Added (preview)

- STREAM sockets can listen on `udp://` endpoints. `zlink_stream_send_unreliable` sends an unreliable message on a channel, and `zlink_stream_get_udp_message_info` reads the UDP details of a received packet header (#6765, #6772).
- New STREAM options: `ZLINK_STREAM_OPT_UDP_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PROTOCOL_ID`, `ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY`, `ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS`.
- The release archives and the Zlink NuGet package carry the `zlink_udp_client` library (#6764).
- UDP is a preview: its API may change in a minor release.
- UDP (preview): one `udp://` listener accepts up to 64 concurrent connections. The 65th is rejected at once (#6819).

## Changes

- Request submit failure cleanup sets the returned result and `errno` from one value; behavior is unchanged (#6730).

## Compatibility

Public API additions only; existing API and ABI are unchanged and linker SOVERSION remains 0.
