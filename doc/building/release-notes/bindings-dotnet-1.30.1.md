[English](./bindings-dotnet-1.30.1.md) | [한국어](./bindings-dotnet-1.30.1.ko.md)

# ZLink .NET binding 1.30.1 release notes

Uses Core 1.30.0. No Core change.

## Changes

- Experimental (not supported): STREAM sockets expose the Core 1.30.0 UDP server API. `ConfigureUdp(privateKey, previousPrivateKey, protocolId, publicAddress)` and `UdpMaxUnreliableBody` on the STREAM options, `IStreamSocket.TrySendUnreliable(routingId, channel, bindingGeneration, headerLength, body)`, and `StreamPacket.UdpInfo` (`StreamUdpMessageInfo`: sequence, binding generation, channel) on received packets (#6784).
- `ZlinkSubmitException.IsMessageTooLarge` documentation now names only the oversized unreliable STREAM body case, as in the STREAM contract (#6784).
- UDP (experimental, not supported): it moves to a QUIC-based transport in 0.37.0. For now one `udp://` listener accepts up to 64 concurrent connections, and the 65th is rejected at once (#6819).
- The `zlink_udp_client` library in this package is the Core 1.30.0 build. The UDP client on main has changed since then (`send` signature; `send_unreliable`, `update_now` and `poll_packet` added) and is not in this package.
