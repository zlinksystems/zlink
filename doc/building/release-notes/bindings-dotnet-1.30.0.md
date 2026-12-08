[English](./bindings-dotnet-1.30.0.md) | [한국어](./bindings-dotnet-1.30.0.ko.md)

# ZLink .NET binding 1.30.0 release notes

Uses Core 1.30.0.

## Changes

- Added `ZlinkSubmitException.IsMessageTooLarge`, true when the submit failed with `InvalidArgument` and native errno `EMSGSIZE` (message larger than the allowed size, such as an oversized STREAM UDP unreliable message) (#6792).
- The Zlink NuGet package now carries the `zlink_udp_client` native library (`runtimes/linux-x64/native/libzlink_udp_client.so`, `runtimes/win-x64/native/zlink_udp_client.dll`). UDP is a preview (#6764).

## Core 1.30.0 included

- Preview: STREAM sockets can listen on `udp://` endpoints. `zlink_stream_send_unreliable` sends an unreliable message on a channel, and `zlink_stream_get_udp_message_info` reads the UDP details of a received packet header (#6765, #6772).
- New STREAM options: `ZLINK_STREAM_OPT_UDP_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PREVIOUS_PRIVATE_KEY`, `ZLINK_STREAM_OPT_UDP_PROTOCOL_ID`, `ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY` and `ZLINK_STREAM_OPT_UDP_PUBLIC_ADDRESS`.
- The Core release archives and the Zlink NuGet package carry the `zlink_udp_client` library (#6764).
- The UDP API is a preview and may change in a minor release.
- Request submit failure cleanup sets the returned result and `errno` from one value; behavior is unchanged (#6730).
