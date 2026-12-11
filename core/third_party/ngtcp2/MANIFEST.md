# ngtcp2 v1.26.0

| Item | Value |
| --- | --- |
| Upstream tag | [v1.26.0](https://github.com/ngtcp2/ngtcp2/releases/tag/v1.26.0) |
| Upstream commit | `6a22a4d7a111f6b52391910e40ad3681a09cfb9c` |
| Source archive | [ngtcp2-1.26.0.tar.xz](https://github.com/ngtcp2/ngtcp2/releases/download/v1.26.0/ngtcp2-1.26.0.tar.xz) |
| Source archive SHA-256 | `7804aa0fa1c39942ba322a90805824c37231f7675b08d0c3cc4332858a7b085e` |
| License | [MIT](COPYING) |
| Patches | none |

The client-only QUIC module (`core/quic/client`) links ngtcp2 statically with
its OpenSSL 3.5 helper (`libngtcp2_crypto_ossl`, built on `SSL_set_quic_tls_cbs`).
The files here are byte-identical to the release archive.

Imported from the archive:

- `lib/*.c`, `lib/*.h`, `lib/includes/ngtcp2/ngtcp2.h`, `lib/includes/ngtcp2/version.h`
- `crypto/shared.c`, `crypto/shared.h`
- `crypto/includes/ngtcp2/ngtcp2_crypto.h`, `crypto/includes/ngtcp2/ngtcp2_crypto_ossl.h`
- `crypto/ossl/ossl.c`
- `COPYING`

Excluded from the archive:

- `examples/`, `tests/`, `doc/`, `third-party/`, `cmake/`, `m4/`
- `crypto/boringssl/`, `crypto/gnutls/`, `crypto/picotls/`, `crypto/quictls/`,
  `crypto/wolfssl/` and their headers, `crypto/cryptotest.c`, `crypto/shared_test.*`
- Autotools and CMake build files (`configure*`, `Makefile.*`, `CMakeLists.txt`,
  `CMakeOptions.txt`, `cmakeconfig.h.in`, `config.h.in`, `lib/config.cmake.in`, `*.pc.in`)
- `AUTHORS`, `ChangeLog`, `NEWS`, `README*`, `INSTALL`

The build rules live in `core/quic/client/cmake/ngtcp2.cmake`, not in this tree.
`.gitignore` only re-includes `lib/`, which the repository-wide ignore rule hides.

To refresh the import, verify the archive SHA-256 above before extracting it
and copy the listed files over this directory.
