[English](./bindings-java-1.30.0.md) | [한국어](./bindings-java-1.30.0.ko.md)

# ZLink Java binding 1.30.0 release notes

Uses Core 1.30.0.

## Changes

- No Java binding source changes since 1.29.0.

## Core 1.30.0 included

- Preview: STREAM sockets can listen on `udp://` endpoints. `zlink_stream_send_unreliable` sends an unreliable message on a channel, and `zlink_stream_get_udp_message_info` reads the UDP details of a received packet header (#6765, #6772).
- New STREAM options: `ZLINK_STREAM_OPT_UDP_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PROTOCOL_ID`, `ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY` and `ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS`.
- The Core release archives and the Zlink NuGet package carry the `zlink_udp_client` library (#6764).
- The UDP API is a preview and may change in a minor release.
- Request submit failure cleanup sets the returned result and `errno` from one value; behavior is unchanged (#6730).
