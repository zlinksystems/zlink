[English](./framework-cpp-0.36.0.md) | [한국어](./framework-cpp-0.36.0.ko.md)

# ZLink C++ Framework 0.36.0 Release Notes

Framework 0.36.0 uses the C++ binding 1.30.1 and Core 1.30.0.

## Distribution

- The linux-x64 and win-x64 Framework archives include the UDP issuer. (#6608)
- The linux-arm64 and macos-arm64 prebuilt archives include the UDP issuer. (#6634, #6645)
- UDP (experimental, not supported): it moves to a QUIC-based transport in 0.37.0. For now one `udp://` listener accepts up to 64 concurrent connections, and the 65th is rejected at once (#6819).

## Defect Fixes

- A manually configured ClientServer Server without a Store appears in the public target snapshot. (#6666)

## Behavior Changes

- Stream nodes without a mesh use the Core STREAM transport when TLS and WebSocket are disabled. (#6652)

## Performance

- Plain TCP Core STREAM reception drains a readiness batch using grouped permits and wakes queued work at the end of the batch. (#6684)
- STREAM trace configuration is read once per process instead of once per received packet. (#6710)
- `active_actor_count` reads the shared inventory count without creating an Actor list. (#6642)
- RouteMesh status reads reuse existing peer and channel projections when the public state has not changed. (#6630)

## Source Builds

- C++ source builds use a separately compiled diagnostic credential masker, reducing header compilation work. (#6657)
- Authority and relocation translation units include only the generated codec headers they use. (#6693, #6694)
- Authority and relocation functions are split across translation units to reduce peak compiler memory use. (#6704)
- Building the C++ Framework from the repository requires generated headers under `framework/runtime/wire`. CMake directs users to `scripts/wire/fetch-wire.sh` when they are missing. Source archives include the wire copy pinned by `framework/wire.lock`. (#6602)

## Connect Token Verification

- `stream_t` exposes `connect_tokens_t connect_tokens () const;`, whose `try_verify` API is `std::optional<connect_token_claims_t> try_verify (std::span<const std::uint8_t> token, std::uint64_t client_id) const;`. (#6568)
- The runtime metrics include the `zlink.stream.connect_token.validations` counter. (#6614, #6616)

## Known Limitations

- Stream client→server throughput: the Framework reaches 30.15% of the C++ binding (C++ session-echo-only measurement, 1 KiB messages, 100 connections). The Framework sends typed JSON messages while the binding sends raw bytes. (#1644)
- When an Instance Spot is first created, the receiving node does not recheck placement, so if the first server chosen by the sender is already full, creation and the first message end with `unavailable`. Fixed in 0.37.0 (#6831).

## Install

Choose a Framework archive for your platform from the [GitHub Release](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.36.0).

The release tag is [`framework-cpp/v0.36.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.36.0).

## Public API Changes

- Removed `max_send_payload_size` and `max_receive_payload_size` from `zlink::stream_connector::connector_options_t`. The connector puts no limit on the size of a message; only the server `MaxMessageSize` limits message size (stream-connector common spec §4.7). Code that used these options on 0.35.x must remove them. (#6793, d901301e19)
- The same change removed the error code `error_code_t::frame_too_large` (Unreal `EZLinkStreamErrorCode::FrameTooLarge`), and `compression_codec_t::decompress(payload, max_decompressed_size)` became `decompress(payload)`. Decompressed results have no size limit either. (#6793, 56ec62322a)

## Behavior Change Candidates

- Apart from the connector size options removal above, no confirmed public API breaking change was identified. #6652 changes the internal transport for Stream nodes without a mesh when TLS and WebSocket are disabled. Users relying on connection lifetime, errors, or address behavior from the former Asio path should check compatibility. The PR says drain rejection, Actor detach, and session addresses were aligned with the Core path.
