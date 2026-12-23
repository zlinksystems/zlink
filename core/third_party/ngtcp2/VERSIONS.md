# ngtcp2 source pin

- Release: ngtcp2 v1.26.0 (latest stable release selected 2026-12-12)
- Signed tag: `v1.26.0`
- Commit: `6a22a4d7a111f6b52391910e40ad3681a09cfb9c`
- Source archive: `https://codeload.github.com/ngtcp2/ngtcp2/tar.gz/refs/tags/v1.26.0`
- Source archive SHA-256: `bbaa61613f9e79619075f1ce5347f7aa008fd4ee4ffd6964afba4a48ec1dd689`
- OpenSSL 3.5 helper from the same revision: `libngtcp2_crypto_ossl_static` (upstream CMake target); v1.26.0 README documents it as `libngtcp2_crypto_ossl`, and describes OpenSSL >= 3.5.0 support as experimental.
- Local patches: none to upstream sources. Differences from the v1.26.0 archive (476 entries compared): `LICENSE` is a copy of upstream `COPYING`; `tests/munit` is not vendored; `doc/make.bat` differs only in line endings.
- The 2026-12-09 prototype source was lost. The only remaining source revision record is commit prefix `0836bfb390`; it is not treated as a recoverable pin and no reproduction was attempted.
