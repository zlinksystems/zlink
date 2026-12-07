[English](./framework-cpp-0.36.0.md) | [한국어](./framework-cpp-0.36.0.ko.md)

# ZLink C++ Framework 0.36.0 Release Notes

Framework 0.36.0 uses the C++ binding 1.27.0 and Core 1.27.0.

## Distribution

- The linux-x64 and win-x64 Framework archives include the UDP issuer. (#6608)
- The linux-arm64 and macos-arm64 prebuilt archives include the UDP issuer. (#6634, #6645)

## Behavior Changes

- Stream nodes without a mesh use the Core STREAM transport when TLS and WebSocket are disabled. (#6652)

## Performance

- `active_actor_count` reads the shared inventory count without creating an Actor list. (#6642)
- RouteMesh status reads reuse existing peer and channel projections when the public state has not changed. (#6630)

## Source Builds

- Building the C++ Framework from the repository requires generated headers under `framework/runtime/wire`. CMake directs users to `scripts/wire/fetch-wire.sh` when they are missing. Source archives include the wire copy pinned by `framework/wire.lock`. (#6602)

## Connect Token Verification

- `stream_t` exposes `connect_tokens_t connect_tokens () const;`, whose `try_verify` API is `std::optional<connect_token_claims_t> try_verify (std::span<const std::uint8_t> token, std::uint64_t client_id) const;`. (#6568)
- The runtime metrics include the `zlink.stream.connect_token.validations` counter. (#6614, #6616)

## Install

Choose a Framework archive for your platform from the [GitHub Release](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.36.0).

The release tag is [`framework-cpp/v0.36.0`](https://github.com/zlink-systems/zlink/releases/tag/framework-cpp%2Fv0.36.0).

## Behavior Change Candidates

- No confirmed public API breaking change was identified. #6652 changes the internal transport for Stream nodes without a mesh when TLS and WebSocket are disabled. Users relying on connection lifetime, errors, or address behavior from the former Asio path should check compatibility. The PR says drain rejection, Actor detach, and session addresses were aligned with the Core path.
- #6627 removes the send-call reservation gate in the C++ binding and leaves close-race error decisions to Core. The repository pin is 1.27.0; whether that published binding package contains this change and whether users see an error difference are not confirmed.
