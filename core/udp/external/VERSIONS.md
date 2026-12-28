# UDP prototype vendored versions

The yojimbo tree is the upstream `v1.15.2` tag at commit
`f0cde95f5a27ca345f83dad65dc36712366077db` with the one local patch listed in
"Local patches" below. Everything else is unmodified upstream.

| Component | Version | Evidence |
|---|---:|---|
| yojimbo | 1.15.2 | `include/yojimbo_config.h` |
| netcode | 1.4.9 | `netcode/netcode.h`; above the 1.4.5 token-reuse fix and the upstream manifest's 1.4.6 minimum |
| reliable | 1.4.5 | `reliable/reliable.h` |
| serialize | 2.1.3 | `serialize/serialize.h` |
| tlsf | bundled snapshot; no release version declared | no version identifier is declared in the vendored TLSF sources |
| sodium | bundled subset tracking libsodium 1.0.22 | `sodium/NOTES.md` |

The upstream `dependencies.manifest` pins serialize 2.1.3, reliable 1.4.5,
and netcode 1.4.9. No netcode replacement was needed: the checked-in copy is
newer than the required v1.4.5 token-reuse fix.

## Vendored yojimbo file selection

The retained tree contains the translation units selected by
`core/udp/CMakeLists.txt`, their recursive local `#include` closure
for both crypto backends, and every license file. This retains
`source/*.cpp`, the reachable headers in `include/`, `source/`, `netcode/`,
`reliable/`, `serialize/`, `sodium/`, and `tlsf/`, the compiled
`netcode/netcode.c`, `reliable/reliable.c`, `sodium/sodium.c`, and
`tlsf/tlsf.c`, the `shared.h` included by `tests/interop_peer.cpp`, plus
`LICENCE`.

Removed directories: `.github/`, `cmake/`, `fuzz/` (including its corpora and
dictionaries), `matcher/`, and `tools/`. They contain upstream automation,
packaging, examples, fuzzing, or development utilities that this build does
not compile or include.

Removed individual files: `.clang-format`, `.gitignore`, `.mailmap`,
`BUILDING.md`, `CLAUDE.md`, `CMakeLists.txt`, `CONTRIBUTING.md`, `INSTALL.md`,
`README.md`, `ROADMAP.md`, `SECURITY.md`, `STANDARD.md`, `STATE-MACHINE.md`,
`USAGE.md`, `client.cpp`, `custom_packet_io_test.cpp`,
`dependencies.manifest`, `doxygen.config`, `loopback.cpp`, `server.cpp`,
`soak.cpp`, `test.cpp`, `test_layout_debug.cpp`,
`test_layout_release.cpp`, `sodium/.clang-format`, `sodium/NOTES.md`, and
`tlsf/.clang-format`. These files are not build inputs or license notices;
`SECURITY.md` describes upstream vulnerability reporting and is not needed to
build or identify the retained code. `shared.h` remains because the project's
interop test includes it; the upstream example programs that also include it
are removed. The upstream `LICENCE` remains.

## Local patches

Approved by the CEO on 2026-12-08 (zlink-systems/zlink#6533 scope 5; zlink-docs
 §5.2 exception). The reason is
connect-token key rotation (same spec §3.1). Upstream netcode accepts one server
private key, so tokens issued with the previous key during a rotation would be
rejected. The packet-generation entry point lets Core retain snapshots until a
packet contains them. Reapply and retest the patch whenever the upstream tag
changes.

| File | Function or type | Change |
|---|---|---|
| `netcode/netcode.c` | `netcode_socket_create` | Create sockets as non-inheritable atomically where supported (`SOCK_CLOEXEC` on POSIX; `WSA_FLAG_NO_HANDLE_INHERIT` on Windows); retain the `fcntl` fallback on macOS. |
| `netcode/netcode.h`, `netcode/netcode.c` | `netcode_server_config_t` | Add the previous key, token-rejected callback, and authenticated-issuance validation settings. |
| `netcode/netcode.c` | `netcode_read_packet_with_keys` | Retry private-token decryption with the previous key and clear the scratch copy on failure. |
| `netcode/netcode.c` | Server request processing and teardown | Validate the authenticated issue time, report token rejections, and erase both configured keys on destroy. |
| `netcode/netcode.c` | `NETCODE_CONNECT_TOKEN_ISSUE_CLOCK_SKEW_SECONDS` | Name the five-second issue-time tolerance from the Framework UDP transport draft §3.1. |
| `netcode/netcode.c` | `NETCODE_CONNECT_TOKEN_LIFETIME_CLOCK_SKEW_SECONDS` | Accept an observed token lifetime of 61 s and reject 62 s for the fixed 60 s maximum (02-udp-transport.md:97,112). |
| `include/yojimbo_adapter.h`, `include/yojimbo_server.h`, `source/yojimbo_server.cpp` | `Adapter::OnServerTokenRejected`, `Server::StartWithTokenValidation` | Pass the previous key and the token-rejection callback to netcode. Erase key copies after start and on destruction. |
| `include/yojimbo_channel.h`, `include/yojimbo_unreliable_unordered_channel.h`, `source/yojimbo_unreliable_unordered_channel.cpp`, `include/yojimbo_connection.h`, `source/yojimbo_connection.cpp`, `include/yojimbo_server.h`, `source/yojimbo_server.cpp` | `Connection::GeneratePacket`, `Server::SendPacket` | Accept a temporary source for one unreliable channel and return the serialized message count. |
| `include/yojimbo_server.h` | `Server::GetConfig` | Let the derived fast tick server read its packet size and fragment resend interval from the server configuration. |
