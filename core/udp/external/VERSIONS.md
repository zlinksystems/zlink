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
connect-token key rotation (same spec §3.1): upstream netcode accepts one server
private key, so tokens issued with the previous key during a rotation would be
rejected. Reapply and retest this patch whenever the upstream tag changes.

| File | Function or type | Change |
|---|---|---|
| ,  | ,  | Optional , a token-rejected callback, and an authenticated-issuance check flag. |
|  |  (now a wrapper of ) | Decrypt the private connect token with the current key, then the previous key; zero the scratch copy on failure. |
|  | , ,  | Reject tokens whose authenticated issue time (user data bytes 0-7) is before the server start, after the expiry, or in the future; report rejections; wipe the previous key on destroy. |
| , ,  |  start with token validation,  | Pass the keys and the rejection callback through to netcode. |
| ,  |  | Optionally discard unreliable messages left over after packet generation (latest-only channel, spec §3.3). |

