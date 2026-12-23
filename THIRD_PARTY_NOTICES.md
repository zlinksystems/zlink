# Third-Party Notices

This repository contains third-party source code and/or redistributable binaries.
This file summarizes known components and where their license texts are located.

## Bundled source dependencies (shipped)

These are vendored into `core/` and are part of what `core/` and its
bindings build and distribute.

- ngtcp2 v1.26.0
  - Location: `core/third_party/ngtcp2/`
  - License text: `core/third_party/ngtcp2/LICENSE`
  - License type: MIT

- Boost (header-only subset)
  - Location: `core/external/boost/`
  - License text: `core/external/boost/LICENSE_1_0.txt`
  - License type: Boost Software License 1.0

- moodycamel::ConcurrentQueue v1.0.3
  - Location: `core/external/moodycamel/`
  - License text: `core/external/moodycamel/LICENSE`
  - License type: Simplified BSD (2-Clause). The license file also offers a
    second option, the Boost Software License 1.0, as an alternative;
    either satisfies redistribution.

- wepoll v1.5.8
  - Location: `core/external/wepoll/`
  - License text: `core/external/wepoll/license.txt`
  - License type: BSD-2-Clause style

- Unity test framework
  - Location: `core/external/unity/`
  - License text: `core/external/unity/license.txt`
  - License type: MIT
  - Scope: used to build and run `core/`'s C unit tests; not linked into
    the shipped `core`/`zlink` library itself.

- SHA1 implementation (WIDE Project)
  - Location: `core/external/sha1/`
  - License text: `core/external/sha1/license.txt`
  - License type: BSD-3-Clause style

## QUIC client library (shipped)

`zlink_quic_client` links ngtcp2 (listed above) and the component below
statically. The packages that carry the library include
`core/quic-client/NOTICE` with both license texts.

- OpenSSL 3.5 (version and SHA-256 pinned in `core/quic-client/build-openssl-linux.sh`)
  - Location: downloaded at build time, not vendored
  - License text: `core/quic-client/NOTICE`
  - License type: Apache-2.0

## Standalone connect-token issuer (shipped)

- netcode 1.02 token codec, © 2017–2026 Más Bandwidth LLC
  - Location: `core/connect-token/src/netcode_token.c` and `netcode_token.h`
  - License text: `core/connect-token/NOTICE`
  - License type: BSD-3-Clause
  - Scope: `zlink_udp_issuer` and its native test reader.

## Bundled etcd protocol definitions (shipped)

These unmodified protocol definitions are shared by the official etcd Location
Store providers and are included in the Node etcd package. File provenance,
versions and SHA-256 hashes are recorded in
`framework/runtime/protocol/etcd/README.ko.md`.

- etcd v3.6.16
  - Location: `framework/runtime/protocol/etcd/v3.6.16/etcd/api/`
  - Upstream: https://github.com/etcd-io/etcd/tree/v3.6.16/api
  - License text: `framework/runtime/protocol/etcd/v3.6.16/licenses/etcd-LICENSE`
  - License type: Apache License 2.0

- gogo/protobuf v1.3.2 (`gogoproto/gogo.proto`)
  - Location: `framework/runtime/protocol/etcd/v3.6.16/gogoproto/`
  - Upstream: https://github.com/gogo/protobuf/tree/v1.3.2/gogoproto
  - License text: `framework/runtime/protocol/etcd/v3.6.16/licenses/gogo-protobuf-LICENSE`
  - License type: BSD 3-Clause License

- googleapis, commit `0adf469dcd7822bf5bc058a7b0217f5558a75643`
  - Location: `framework/runtime/protocol/etcd/v3.6.16/google/api/`
  - Upstream: https://github.com/googleapis/googleapis/tree/0adf469dcd7822bf5bc058a7b0217f5558a75643/google/api
  - License text: `framework/runtime/protocol/etcd/v3.6.16/licenses/googleapis-LICENSE`
  - License type: Apache License 2.0

- grpc-gateway v2.29.0 (OpenAPI v2 options)
  - Location: `framework/runtime/protocol/etcd/v3.6.16/protoc-gen-openapiv2/options/`
  - Upstream: https://github.com/grpc-ecosystem/grpc-gateway/tree/v2.29.0/protoc-gen-openapiv2/options
  - License text: `framework/runtime/protocol/etcd/v3.6.16/licenses/grpc-gateway-LICENSE`
  - License type: Apache License 2.0

## Vendored source used only for benchmarks (not shipped)

These trees are used to build comparison benchmarks under
`bindings/c/bench/`. They are not part of `core/`, any binding package, or
any release archive — they exist only to compile side-by-side benchmark
binaries that are run locally and are never distributed.

- CppServer (bundled as `.../cppserver/upstream/`, version 1.0.5.0 per its
  own `include/server/version.h`)
  - Location: `bindings/c/bench/with_stream/stacks/cppserver/upstream/`
  - Upstream: https://github.com/chronoxor/CppServer
  - License text: `bindings/c/bench/with_stream/stacks/cppserver/upstream/LICENSE`
  - License type: MIT
  - Scope: bench-only comparison stack for the `with_stream` benchmark; not
    built as part of `bindings/c` itself and not shipped in any package.
    CppServer's own build additionally references further third-party
    modules (asio, Catch2, CppCommon, etc.) via `.gitlinks`/CMake, but those
    are fetched at build time and are not vendored into this repository.

- libzmq public API headers (`zmq.h`, `zmq_utils.h`), v4.3.5 per their own
  `ZMQ_VERSION_*` macros
  - Location (three identical copies): `bindings/c/bench/with_routing/libzmq/libzmq_dist/`,
    `bindings/c/bench/with_stream/stacks/zmq/libzmq_dist/`,
    `bindings/c/bench/with_zmq/libzmq/libzmq_dist/` (each with `linux-x64`
    and `windows-x64` variants)
  - Upstream: https://github.com/zeromq/libzmq
  - License text: none is bundled alongside these headers; each header
    carries its own `SPDX-License-Identifier: MPL-2.0` line instead
  - License type: MPL-2.0 (as declared in-file — the same license already
    used by `core/` and `bindings/`, so no additional obligation is created)
  - Scope: header-only, used to compile benchmark code against libzmq for
    comparison; the compiled libzmq library itself is not vendored in the
    repository, and none of this is shipped in any package.

## Build-tooling binaries (not shipped)

- Gradle Wrapper (`gradle-wrapper.jar`, `gradlew`, `gradlew.bat`)
  - Location: `bindings/java/gradle/wrapper/gradle-wrapper.jar` with
    `bindings/java/gradlew` and `bindings/java/gradlew.bat`;
    `framework/languages/java/gradle/wrapper/gradle-wrapper.jar` with
    `framework/languages/java/gradlew` and `framework/languages/java/gradlew.bat`;
    `framework/languages/java/samples/gradle/wrapper/gradle-wrapper.jar` with
    `framework/languages/java/samples/gradlew` and
    `framework/languages/java/samples/gradlew.bat`
  - Upstream: https://gradle.org (the Gradle build tool's wrapper module)
  - License text: not present as a separate file in this repository;
    `gradle-wrapper.jar` embeds its own copy at `META-INF/LICENSE`, and each
    `gradlew`/`gradlew.bat` script states the same license inline in its
    header comment
  - License type: Apache License 2.0
  - Scope: standard Gradle build-bootstrap tooling, committed so a checkout
    can build without a pre-installed Gradle; it is not zlink source, is not
    compiled into any binding or framework artifact, and is not part of any
    published package (Maven or otherwise).

## Bundled runtime binaries in bindings

The following folders include prebuilt runtime binaries for convenience:

- `bindings/node/prebuilds/`
- `bindings/dotnet/runtimes/*/native/`
- `bindings/java/src/main/resources/native/`
- `bindings/cpp/native/`
- `bindings/python/src/zlink/native/`

These artifacts may include components such as:

- zlink/libzlink binaries
- Microsoft Visual C++ runtime DLLs (Windows targets)
- OpenSSL runtime libraries, depending on package/target

When redistributing these artifacts, ensure the corresponding third-party
license obligations are met for your target platform and package format.

## Origin of `core/`

`core/` began as a fork of [libzmq](https://github.com/zeromq/libzmq) v4.3.5,
narrowed to a smaller set of socket patterns and re-platformed onto Boost.Asio
and OpenSSL (see `core/doc/guide/design-rationale.ko.md` for the technical
rationale). Separately, as public upstream history: libzmq v4.3.5 is the
release at which the libzmq project itself completed relicensing from
LGPLv3 + static-linking exception to MPL-2.0. `core/` therefore carries the
MPL-2.0 license forward from that upstream lineage. The upstream copyright
holders and contributors are recorded verbatim (as of v4.3.5) in
[`core/AUTHORS`](./core/AUTHORS), vendored from libzmq for that reason.

## Project License

This repository uses three licenses, split by layer:

- `core/` and `bindings/` (per-language native bindings) are licensed under
  MPL-2.0. See `LICENSE`.
- The server Framework runtime under `framework/` is licensed under zlink
  License 1.0. Versions before 1.0.0 are free regardless
  of machine count; starting with 1.0.0, one server machine is free and each
  additional machine requires a paid license. Releases through 0.30.0 remain
  under FSL-1.1-ALv2. See `framework/LICENSE` for the full license text.
- Client connectors, all eight shared C++ headers under
  `framework/languages/cpp/common/include/`, Node `stream-wire` used by
  connectors and the Framework runtime, and example code under language-specific
  `samples/`, `tutorial/`, `quickstart/`, and `framework/languages/shared_sample/`
  are licensed under Apache-2.0. Connector tests, performance-gate source, and
  connector e2e fixtures use the Elastic License 2.0.
  Packages include the Apache license text where their packaging configuration
  bundles a license file; the canonical text is
  `framework/languages/cpp/http-client/LICENSE`.
- Each language's `http-client` package under `framework/` (a thin wrapper
  over that platform's commonly used HTTP client library — .NET's
  `System.Net.Http`, Java/Kotlin's `java.net.http`, Node's `undici`, C++'s
  Boost.Beast) is licensed under Apache License 2.0 because it wraps a
  permissively licensed library. The .NET and Node packages declare this in
  their manifests; the Java and Kotlin packages receive it from the shared Gradle
  publish configuration; the C++ package ships the license text alongside
  its sources.

Unless otherwise noted, source code outside `framework/` is licensed under
MPL-2.0.
