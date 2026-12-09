[English](./bindings-cpp-1.30.1.md) | [한국어](./bindings-cpp-1.30.1.ko.md)

# ZLink C++ binding 1.30.1 release notes

Uses Core 1.30.0. No Core change.

## Changes

- Experimental (not supported): STREAM sockets expose the Core 1.30.0 UDP server API. `udp_server_settings(key, previous_key, protocol_id, public_address)` on the STREAM options, `stream_socket::send_unreliable(target_rid, channel, binding_generation, header_length, body)`, and `udp_message_info()` (`stream_udp_message_info_t`: sequence, binding generation, channel) on received packets (#6787).
- UDP (experimental, not supported): it moves to a QUIC-based transport in 0.37.0. For now one `udp://` listener accepts up to 64 concurrent connections, and the 65th is rejected at once (#6819).
