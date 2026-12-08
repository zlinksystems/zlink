[English](./bindings-python-1.30.0.md) | [한국어](./bindings-python-1.30.0.ko.md)

# ZLink Python binding 1.30.0 release notes

Uses Core 1.30.0.

## Changes

- The request/reply hot path (request staging, completion drain and reply delivery) is faster; every exact `bytes`/`bytearray` request part is now kept as a `bytes` snapshot regardless of size. Public Future, cancel, timeout and reply lifetime contracts are unchanged (#6801).

## Core 1.30.0 included

- Preview: STREAM sockets can listen on `udp://` endpoints. `zlink_stream_send_unreliable` sends an unreliable message on a channel, and `zlink_stream_get_udp_message_info` reads the UDP details of a received packet header (#6765, #6772).
- New STREAM options: `ZLINK_STREAM_OPT_UDP_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PROTOCOL_ID`, `ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY` and `ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS`.
- The Core release archives and the Zlink NuGet package carry the `zlink_udp_client` library (#6764).
- The UDP API is a preview and may change in a minor release.
- Request submit failure cleanup sets the returned result and `errno` from one value; behavior is unchanged (#6730).
