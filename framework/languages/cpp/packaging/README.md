# C++ Framework package dependencies

Both installed static and shared Framework packages expose `opentelemetry-cpp::api` as a
public CMake dependency. Package configuration finds the OpenTelemetry C++ `api` component.
Applications select and link their SDK, readers and exporters separately; these components
are not Framework public dependencies. The Unreal connector package remains independent
of the server Framework and its OpenTelemetry dependency.

After configuring the application-owned SDK provider `sdk`, pass it before host startup:

```cpp
auto app = zlink::framework::app_t::create();
app.use_metric_provider(
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider>(sdk));
return app.run(argc, argv);
```

The [C++ README](../README.md) contains the complete provider injection example.
The provider implementation must use the same OpenTelemetry ABI namespace and compatible
API headers, C++ standard library configuration, compiler ABI and runtime library as the
Framework package. Windows applications and DLLs must use compatible CRT settings and keep
the provider implementation module loaded until callback removal and host destruction.
The Linux package consumer tests for this change use the installed vcpkg OpenTelemetry
1.28.0 API and SDK with ABI namespace v1. Compatibility with other versions or Windows CRT
combinations requires separate validation.

## Toolchain requirements of the prebuilt archives

`scripts/write-package-requirements.py` reads the glibc, libstdc++, macOS and MSVC runtime
requirements from the libraries of an archive and writes them into
`include/zlink/stream_connector/detail/package_requirements.hpp`. It also makes every C++ header under
`include/zlink` of the archive include that file first, so an unsuitable toolchain stops at the
compiler with the reason, before the errors it causes elsewhere. A toolchain that can work, such as
`/MT`, an older GCC on a new distribution or a macOS deployment target from 13.3 up to that of the
libraries, only gets a notice. No ZLink header compiles for macOS before 13.3, so that is refused. The Framework headers
compile from 14.0; below it, the compiler gives the notice and then its own error.
An installation built from source has no such file.
`tests/Zlink.Framework.PackageTests/toolchain_consumer.cmake` checks both sides.

## STREAM connect token verification (UDP issuer)

Verification needs the shared `zlink_udp_issuer` library (`libzlink_udp_issuer.so` on
Linux, `zlink_udp_issuer.dll` on Windows). Core's packages do not carry it, so the
`linux-x64` and `windows-x64` Framework archives do: `scripts/package-prebuilt.sh` takes
an install of `core/udp` (`-DBUILD_SHARED_LIBS=ON -DZLINK_UDP_CRYPTO=openssl`; Windows uses
static OpenSSL) from `ZLINK_FRAMEWORK_CPP_UDP_ISSUER_PREFIX`, installs the one library into
`lib/` (Linux) or `bin/` (Windows), and fails when the archive does not hold exactly one.
A source build finds it as `zlink::udp_issuer` through `find_package(zlink_udp_issuer
CONFIG)` in `CMAKE_PREFIX_PATH` or `ZLINK_FRAMEWORK_CPP_UDP_ISSUER_PREFIX`; without it,
registrations that enable verification fail at startup with `not_configured`.

