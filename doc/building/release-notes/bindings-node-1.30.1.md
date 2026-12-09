[English](./bindings-node-1.30.1.md) | [한국어](./bindings-node-1.30.1.ko.md)

# ZLink Node.js binding 1.30.1 release notes

Uses Core 1.30.0. No Core change.

## Changes

- Experimental (not supported): STREAM sockets expose the Core 1.30.0 UDP server API. `configureUdp(key, previousKey, protocolId, publicAddress?)` sets the UDP keys and protocol id, `sendUnreliable(routingId, channel, bindingGeneration, headerLength, body)` sends an unreliable message, and a received `StreamPacket` reports its channel, sequence and binding generation through `unreliable` (#6782).
- UDP (experimental, not supported): it moves to a QUIC-based transport in 0.37.0. For now one `udp://` listener accepts up to 64 concurrent connections, and the 65th is rejected at once (#6819).
- The `zlink_udp_client` library in this package is the Core 1.30.0 build. The UDP client on main has changed since then (`send` signature; `send_unreliable`, `update_now` and `poll_packet` added) and is not in this package.
