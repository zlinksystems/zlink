# Packaging

[← Engine Adapters](09-engine-adapters.en.md) | [Table Of Contents](INDEX.en.md) | [Next: Performance Testing →](11-performance.en.md)

---

## Deployment Units

Two packages are distributed through vcpkg and Conan. `zlink::stream_e2e_client` is not a
separate package; it is an interface CMake target included in `zlink-stream-connector`.

| Artifact | vcpkg Package Name | Conan Package Name | Distribution Format |
|--------|----------------|----------------|-----------|
| Stream Connector (client only) | `zlink-stream-connector` | `zlink-stream-connector` | vcpkg, Conan, GitHub Release prebuilt |
| Full Framework (includes Core, C++ binding, Stream Connector) | `zlink-framework` | `zlink-framework` | vcpkg, Conan, GitHub Release prebuilt |
| Unreal plugin | — | — | source plugin + generated ThirdParty package |
| Godot adapter | — | — | source GDExtension |
| Axmol adapter | — | — | source package |

---

## Recipe Source

The vcpkg overlay ports and Conan recipes are distributed at the following paths in
`zlink-cpp-examples` and in the GitHub Release asset
`zlink-framework-cpp-<version>-recipes.tar.gz`.

- `packages/vcpkg` (`zlink-stream-connector`, `zlink-framework`)
- `packages/conan/zlink-stream-connector`
- `packages/conan/zlink-framework`
- `quickstart/conanfile.txt`

During release, `.github/workflows/cpp-packages-check.yml` automatically verifies install,
build, and run steps for both package managers across all four platforms (`linux-x64`,
`linux-arm64`, `macos-arm64`, `windows-x64`).

---

## vcpkg

### Installation

Run these commands from `zlink-cpp-examples/quickstart`.

```bash
# Client only (Stream Connector)
vcpkg install zlink-stream-connector --overlay-ports=../packages/vcpkg

# Full server Framework (includes Core, C++ binding, and Stream Connector)
vcpkg install zlink-framework --overlay-ports=../packages/vcpkg
```

Configure and build the consumer project with the vcpkg toolchain. On Windows, add
`--config Release` to `cmake --build`.

```bash
cmake -S . -B build -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
cmake --build build --parallel
```

### CMakeLists.txt

```cmake
find_package(zlink_stream_connector_cpp CONFIG REQUIRED)

target_link_libraries(my_game PRIVATE zlink::stream_connector)
```

---

## Conan

### Installation

Run these commands from `zlink-cpp-examples/quickstart`. `-s:a compiler.cppstd=17` builds
third-party dependencies with C++17 while the consumer CMake sets C++20 via
`target_compile_features(... PRIVATE cxx_std_20)`. On Windows, add `--config Release` to
`cmake --build`.

```bash
conan profile detect

# Client only (Stream Connector)
conan create ../packages/conan/zlink-stream-connector --build=missing -s:a compiler.cppstd=17
conan install --requires="zlink-stream-connector/<version>" -g CMakeDeps -g CMakeToolchain \
  --build=missing -s:a compiler.cppstd=17 --output-folder=build
cmake -S . -B build -DCMAKE_TOOLCHAIN_FILE=build/conan_toolchain.cmake -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
```

For the full server Framework, use the `zlink-framework` recipe.

```bash
conan create ../packages/conan/zlink-framework --build=missing -s:a compiler.cppstd=17
conan install . --build=missing -s:a compiler.cppstd=17 --output-folder=build
```

### conanfile.txt

```ini
[requires]
zlink-stream-connector/<version>

[generators]
CMakeDeps
CMakeToolchain
```

### conanfile.py

```python
from conan import ConanFile

class MyGameConan(ConanFile):
    requires = "zlink-stream-connector/<version>"
    generators = "CMakeDeps", "CMakeToolchain"
```

---

## Toolchain and Runtime Requirements

The vcpkg and Conan packages and the GitHub Release prebuilt archive install the same prebuilt
libraries. Consumer toolchains must meet these requirements.

| Platform | Requirement |
| --- | --- |
| Linux | glibc 2.38 or later and libstdc++ (Ubuntu 24.04 and Debian 13 are the first releases that provide both; Clang uses libstdc++ without `-stdlib=libc++`). **GCC 13 or later required**: the Conan recipe rejects GCC versions below 13 (`ConanInvalidConfiguration`). With the archive directly, the header (`package_requirements.hpp`) emits a notice when `_GLIBCXX_RELEASE < 13` |
| macOS | Target macOS 15.0 or later (`CMAKE_OSX_DEPLOYMENT_TARGET`). Between 13.3 and below 15.0, a notice is emitted, but the application can run only on macOS 15.0 or later. Below 13.3, the build fails because the headers require `std::to_chars(double)` (including source builds). Apple Clang / Xcode 16.4 `libc++` requires `-fexperimental-library` for C++20 `stop_token`, which `zlink::framework` propagates as an `INTERFACE` option |
| Windows | **MSVC `/MD` (dynamic CRT) Release required**. Both the vcpkg port (`ONLY_DYNAMIC_LIBRARY ONLY_DYNAMIC_CRT`, `VCPKG_BUILD_TYPE release`) and the Conan recipe (`runtime == "dynamic"`, `runtime_type == "Release"`) reject `/MT` and Debug CRTs. With the archive directly, the header rejects Debug CRTs (`/MDd`, `/MTd`) and `_ITERATOR_DEBUG_LEVEL != 0` with an error and emits a notice for `/MT`. Unpack the archive into a folder with a short path such as `C:\zlink` (MSVC 259-character path limit, `C1083`) |

---

## CMake FetchContent

Builds directly from source, with no vcpkg/Conan.

```cmake
include(FetchContent)

FetchContent_Declare(zlink_stream_connector
    GIT_REPOSITORY https://github.com/zlinksystems/zlink.git
    GIT_TAG        main
    SOURCE_SUBDIR  framework/languages/cpp/connector/core
)
set(ZLINK_STREAM_CONNECTOR_WITH_TLS        ON  CACHE BOOL "")
set(ZLINK_STREAM_CONNECTOR_WITH_WEBSOCKET  ON  CACHE BOOL "")
set(ZLINK_STREAM_CONNECTOR_WITH_LZ4        ON  CACHE BOOL "")

FetchContent_MakeAvailable(zlink_stream_connector)

target_link_libraries(my_game PRIVATE zlink::stream_connector)
```

### CMake Build Options

| Option | Default | Meaning |
|--------|--------|------|
| `ZLINK_STREAM_CONNECTOR_BUILD_E2E_CLIENT` | `ON` | includes the e2e client build |
| `ZLINK_STREAM_CONNECTOR_WITH_TLS` | `ON` | TLS/WSS transport |
| `ZLINK_STREAM_CONNECTOR_WITH_WEBSOCKET` | `ON` | WebSocket/WSS transport |
| `ZLINK_STREAM_CONNECTOR_WITH_LZ4` | `ON` | LZ4 compression |
| `ZLINK_STREAM_CONNECTOR_BUILD_UNREAL` | `ON` | builds the Unreal adapter |
| `ZLINK_STREAM_CONNECTOR_BUILD_GODOT` | `OFF` | builds the Godot adapter |
| `ZLINK_STREAM_CONNECTOR_BUILD_AXMOL` | `OFF` | builds the Axmol adapter |

---

## CMake Target Composition

| Target | Public Include | Purpose |
|--------|---------------|------|
| `zlink::stream_connector` | `zlink/stream_connector.hpp` | core connector |
| `zlink::stream_connector_codecs` | `zlink/framework/codecs/json_stream_*.hpp` | codec extensions |
| `zlink::stream_connector_throwing` | `zlink/stream_connector_throwing.hpp` | throwing adapter |
| `zlink::stream_e2e_client` | `zlink/stream_e2e_client.hpp` | e2e/perf scenario (interface target inside `zlink-stream-connector`) |

All targets above are exported by the `zlink_stream_connector_cpp` CMake config.
`zlink::stream_e2e_client` depends on `zlink::stream_connector` and
`zlink::stream_connector_codecs`.

---

## Engine Adapter Distribution

The Unreal, Godot, and Axmol adapters are distributed as source packages, not through vcpkg/Conan.

| Adapter | Distribution Method | Description |
|--------|---------|------|
| Unreal | source plugin (`.uplugin`) + generated native package | placed under `Plugins/ZLinkStreamConnector/` with `ThirdParty/ZLink/` |
| Godot | source GDExtension | placed under `addons/zlink_stream_connector/` |
| Axmol | CMake source | `third_party/` or FetchContent |

Each adapter either includes the core connector as an internal ThirdParty or references an installed
CMake package. A user of an adapter package doesn't need to install the server framework package.

Unreal Build Tool cannot consume the CMake target graph directly, so
`Tools/package-third-party.cmake` creates a native package from a configured CMake build.
The command below stages the Unreal adapter, C++ binding, Core runtime and Core CMake package,
selected OpenSSL/LZ4 libraries, and a relative manifest under `ThirdParty/ZLink/`.

```bash
cmake \
  -DZLINK_UNREAL_BUILD_DIR=/absolute/path/to/framework/languages/cpp/build \
  -DZLINK_UNREAL_OUTPUT_DIR=/absolute/path/to/ThirdParty/ZLink \
  -DZLINK_UNREAL_CONFIGURATION=Release \
  -P framework/languages/cpp/connector/engines/unreal/Tools/package-third-party.cmake
```

`ZLinkStreamConnector.Build.cs` reads the manifest, validates the include paths,
link libraries, runtime files, and system libraries, and registers them with the Unreal module.
Set `ZLINK_UNREAL_THIRDPARTY_ROOT` to use a package outside the plugin directory. Windows
system libraries such as `ws2_32` and `mswsock`, together with the TLS system dependencies,
are recorded in the manifest. This supplies build/package dependencies without adding
platform branches to the Asio transport runtime. The script installs only the
`StreamConnector` CMake component, records platform/architecture/configuration/compiler
metadata, and rejects a package whose target does not match the Unreal build. The installed
CMake export uses package-relative dependency paths and includes the Windows Core import
library, so a clean consumer does not depend on the producer's build directory.

Before invoking Unreal Build Tool, set `ZLINK_UNREAL_COMPILER_ID` and
`ZLINK_UNREAL_COMPILER_VERSION` to the actual compiler values selected by the Unreal target.
Both values must match the manifest. They are required so a package built with a different
compiler or CRT is rejected instead of being linked silently.
The module uses the `ReadOnlyTargetRules` `Platform`, `Architecture`, and `Configuration`
properties; run the package through the Unreal version's actual UBT to verify that API surface.

---

## Dependency Summary

The vcpkg and Conan recipes require only the third-party dependencies below.

| Dependency | vcpkg Port | Conan Package | Required By |
|--------|-----------|--------------|-------------|
| `nlohmann_json` | `nlohmann-json` | `nlohmann_json` | `zlink-stream-connector`, `zlink-framework` |
| `OpenSSL` | `openssl` | `openssl` | `zlink-framework` |
| `opentelemetry-cpp` | `opentelemetry-cpp` | `opentelemetry-cpp` | `zlink-framework` |
| `protobuf` | `protobuf` | `protobuf` | `zlink-framework` |

On vcpkg, the `zlink-framework` port declares `zlink-stream-connector` as a dependency.
On Conan, each package includes the ZLink files it needs directly.
