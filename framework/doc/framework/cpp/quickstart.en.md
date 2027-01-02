# C++ Quickstart — from Install to a First Request

!!! info "What you get from this chapter"

    You can install the packages and run a minimal project where two processes call each other.

The project lives at
[`framework/languages/cpp/quickstart/`](../../../languages/cpp/quickstart/). The code blocks
below are read from those files when the site is built. Without a location store, two processes
name each other's endpoint directly and exchange one request/reply.

When adding rooms and players, see the [server guide](guide/server/README.en.md) to choose a store for your deployment.

## 0. Clone the examples repository

This chapter's project is `quickstart/` in the `zlink-cpp-examples` repository; `tutorial/`,
the program read by the feature guides, and `samples/` live beside it.

```bash
git clone https://github.com/zlinksystems/zlink-cpp-examples.git
cd zlink-cpp-examples/quickstart
```

`main` is the latest release plus the fixes merged since, with package versions pinned to that
release. An older release is the tag `vA.B.C` (`git checkout vA.B.C`). Send issues and PRs to
`zlinksystems/zlink`.

## 1. Installation

- CMake 3.24 or later, a C++20 compiler. The framework uses C++20 coroutines, and
  `quickstart/CMakeLists.txt` and `bootstrap.cmake` require CMake 3.24 or later (including the
  [IDE](#7-opening-it-in-an-ide) preset)
- Toolchain and runtime constraints are listed in [Toolchain and runtime requirements](#14-toolchain-and-runtime-requirements)

`zlink` is not in the official vcpkg registry or ConanCenter yet. The recipes are provided in
the `zlink-cpp-examples` repository (`packages/vcpkg`, `packages/conan/zlink-stream-connector`,
`packages/conan/zlink-framework`, `quickstart/conanfile.txt`) and as the GitHub Release asset
`zlink-framework-cpp-<version>-recipes.tar.gz`. The packages are `zlink-stream-connector`
for external clients and `zlink-framework` for the full server Framework (including Core and
the C++ binding). During release, `.github/workflows/cpp-packages-check.yml` automatically
verifies vcpkg and Conan install, build, and run steps across the supported platforms (`linux-x64`,
`linux-arm64`, `macos-arm64`, `windows-x64`).

| Path | Setup |
|---|---|
| vcpkg overlay port | Install `zlink-framework` or `zlink-stream-connector` from `../packages/vcpkg` |
| Conan recipe | Run `conan create ../packages/conan/<package>` and then `conan install` |
| GitHub Release | Download and extract `zlink-framework-cpp-<version>-<platform>.tar.gz` (automated by `bootstrap.cmake`) |

The commands of the archive path are in the project's
[`README.md`](../../../languages/cpp/quickstart/README.md).

### 1.1 vcpkg

Run the commands below from `zlink-cpp-examples/quickstart`. The `zlink-framework` port
installs `zlink-stream-connector` and its third-party dependencies (`nlohmann-json`, `openssl`,
`opentelemetry-cpp`, `protobuf`).

```bash
# Full server Framework (includes Core and C++ binding)
vcpkg install zlink-framework --overlay-ports=../packages/vcpkg

# Client only (Stream Connector)
vcpkg install zlink-stream-connector --overlay-ports=../packages/vcpkg
```

After installing `zlink-framework`, configure and build the `quickstart` project with the vcpkg
toolchain. If you installed only `zlink-stream-connector`, configure a separate client project that
uses `find_package(zlink_stream_connector_cpp CONFIG REQUIRED)` because `quickstart` requires
`zlink_framework`. On Windows, add `--config Release` to `cmake --build`.

```bash
cmake -S . -B build-vcpkg \
  -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
cmake --build build-vcpkg --parallel
```

### 1.2 Conan

Run the commands below from `zlink-cpp-examples/quickstart`. `-s:a compiler.cppstd=17` builds
third-party dependencies with C++17 while the consumer CMake sets `cxx_std_20`. The
`zlink-framework` recipe declares `nlohmann_json`, `openssl`, `opentelemetry-cpp`, and
`protobuf`; `zlink-stream-connector` declares `nlohmann_json` only.

```bash
conan profile detect

# Full server Framework (includes Core and C++ binding)
conan create ../packages/conan/zlink-framework --build=missing -s:a compiler.cppstd=17
conan install . --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-framework
cmake -S . -B build-conan-framework \
  -DCMAKE_TOOLCHAIN_FILE=build-conan-framework/conan_toolchain.cmake -DCMAKE_BUILD_TYPE=Release
cmake --build build-conan-framework --parallel
```

`conan install .` reads `quickstart/conanfile.txt`, which requests `zlink-framework/<version>`:

```ini
[requires]
zlink-framework/<version>

[generators]
CMakeDeps
CMakeToolchain
```

For an external client alone, use the `zlink-stream-connector` recipe with a separate output and
build folder.

```bash
conan create ../packages/conan/zlink-stream-connector --build=missing -s:a compiler.cppstd=17
conan install --requires="zlink-stream-connector/<version>" -g CMakeDeps -g CMakeToolchain \
  --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-connector
```

On Windows, add `--config Release` to `cmake --build`.

### 1.3 GitHub Release

Each GitHub Release publishes the platform-specific prebuilt archive
`zlink-framework-cpp-<version>-<platform>.tar.gz` and the package manager recipe archive
`zlink-framework-cpp-<version>-recipes.tar.gz`. `bootstrap.cmake` downloads this platform's
prebuilt archive and extracts it into `.zlink/install/`, placing Core, the C++ binding, the
framework libraries, and third-party libraries into one prefix without a package manager.

The procedure and commands for the archive path are in the project's
[`README.md`](../../../languages/cpp/quickstart/README.md).

### 1.4 Toolchain and runtime requirements

The vcpkg and Conan packages and the GitHub Release prebuilt archive install the same prebuilt
libraries. Consumer toolchains must meet these requirements.

| Platform | Requirement |
| --- | --- |
| Linux | glibc 2.38 or later and libstdc++ (Ubuntu 24.04 and Debian 13 are the first releases that provide both; Clang uses libstdc++ without `-stdlib=libc++`). **GCC 13 or later required**: the Conan recipe rejects GCC versions below 13 in `validate()` (`ConanInvalidConfiguration`). The installed header (`package_requirements.hpp`) emits a notice when `_GLIBCXX_RELEASE < 13`; Linux and macOS thresholds are derived from the published binaries |
| macOS | Target macOS 15.0 or later (`CMAKE_OSX_DEPLOYMENT_TARGET`). Between 13.3 and below 15.0, a notice is emitted, but the application can run only on macOS 15.0 or later. Below 13.3, the build fails because the headers require `std::to_chars(double)` (including source builds). Apple Clang / Xcode 16.4 `libc++` requires `-fexperimental-library` for C++20 `stop_token`, which `zlink::framework` propagates as an `INTERFACE` option |
| Windows | **MSVC `/MD` (dynamic CRT) Release required**. The vcpkg port (`portfile.cmake`) requires a dynamic library and dynamic CRT (`ONLY_DYNAMIC_LIBRARY ONLY_DYNAMIC_CRT`) and installs Release files only (`VCPKG_BUILD_TYPE release`). At consumer compile time, the installed header (`package_requirements.hpp`) rejects Debug CRTs (`/MDd`, `/MTd`) and `_ITERATOR_DEBUG_LEVEL != 0` with an error and emits a notice for `/MT`. The Conan recipe (`conanfile.py`) checks `runtime == "dynamic"` and `runtime_type == "Release"` directly, rejecting both `/MT` and Debug CRTs. Unpack the archive into a folder with a short path such as `C:\zlink` (MSVC 259-character path limit, `C1083`) |

### 1.5 Targets to add when you need them

| Target | When to add it |
| --- | --- |
| `zlink::framework_locations_etcd` | When using the etcd location store for auto-connect ([Location](guide/server/25-location.en.md)) |
| `zlink::framework_codec_messagepack` | To use the MessagePack extension. Protobuf is built into Framework ([Handlers and Message Processing](guide/server/31-handler-dispatch.en.md#3-codecs--turning-a-payload-into-bytes)) |
| `zlink::stream_connector` | When building an external client (a game client, mobile) ([STREAM](guide/server/23-stream.en.md)) |
| `zlink::http_client` | When the server calls out over HTTP ([HTTP Client guide](guide/http-client/README.en.md)) |

The server Framework runtime uses [Elastic License 2.0](../../../LICENSE). Earlier releases remain under the license published with each release.

Client connector packages and code copied from `samples/`, `tutorial/`,
`quickstart/`, and `framework/languages/shared_sample/` use Apache-2.0.
Connector tests, performance-gate source, and connector e2e fixtures use
the Elastic License 2.0.
`core` and `bindings` use MPL-2.0, and `zlink::http_client` uses Apache-2.0.

## 2. The consumer's CMake

Once the installation is done, this is all the consumer writes.

```cmake title="CMakeLists.txt"
--8<-- "framework/languages/cpp/quickstart/CMakeLists.txt"
```

## 3. Shared contract

Message types need `NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE`. The default JSON serializer finds
`to_json`/`from_json` by ADL, so a bare struct does not serialize.

```cpp title="Shared/messages.hpp"
--8<-- "framework/languages/cpp/quickstart/Shared/messages.hpp"
```

## 4. The handling side

`object_role` defaults to `none`; this configuration states it explicitly because it is a
channel-only node. A `routing_id` is required. This example binds to `127.0.0.1`, so only processes on the same host connect
and Windows shows no firewall prompt. When other hosts or containers must connect, bind to a reachable
address and advertise it with `advertise_host`.

```cpp title="Server/main.cpp"
--8<-- "framework/languages/cpp/quickstart/Server/main.cpp"
```

## 5. The calling side

An HTTP handler does not receive route parameters as arguments. It takes an
`http_request_t` and reads `request.route_values`.

```cpp title="Client/main.cpp"
--8<-- "framework/languages/cpp/quickstart/Client/main.cpp"
```

## 6. Run

`bootstrap.cmake` replaces the installation in §1 and configures this project into `build/`. It
downloads this platform's framework prebuilt and extracts it into `.zlink/install/`; it builds
nothing. If `tutorial/` was bootstrapped first, reuse its prefix with
`cmake -DZLINK_ROOT=../tutorial/.zlink -P bootstrap.cmake`.

```bash
cd zlink-cpp-examples/quickstart
cmake -P bootstrap.cmake
cmake --build build --parallel

# Two terminals. Start the server first.
./build/quickstart_server
./build/quickstart_client

curl http://127.0.0.1:5083/hello/world
```

If you unpacked the GitHub Release prebuilt archive of §1 yourself, configure with
`cmake -S . -B build -DCMAKE_PREFIX_PATH=<framework install prefix>` instead of the bootstrap.
The response is `"hello, world"` with status 200.

## 7. Opening it in an IDE

It is a CMake project, so an IDE reads `CMakeLists.txt` and the preset as they are. `bootstrap.cmake`
records the exact arguments it configured this folder with (framework install prefix, C++
standard, generator) as the preset **`zlink`** in `CMakeUserPresets.json`, so **run
§6's `cmake -P bootstrap.cmake` once, open the folder and pick that preset** — that is all. No
environment variable is needed. The preset configures into the same `build/` as §6, so the IDE
continues from the terminal build. `CMakeUserPresets.json` is rewritten by every bootstrap and
ignored by git; it is not edited by hand — to change a value, run the bootstrap again. The
Windows preset is Release only: the prebuilt is built Release, and a Debug consumer cannot link
against it.

### 7.1 Visual Studio 2022 or 2026

The **Desktop development with C++** workload with its **C++ CMake tools for Windows** component is
required.

1. Run `cmake -P bootstrap.cmake` in a terminal (§6).
2. **File → Open → Folder** on `quickstart/`. No solution file is needed.
3. Pick **`zlink bootstrap (Release)`** in the configuration drop-down.
4. **Build → Build All.**
5. Choose `quickstart_server.exe` as the startup item and run it, then run `quickstart_client.exe`
   and check from a terminal.

    ```powershell
    curl http://127.0.0.1:5083/hello/world
    ```

### 7.2 Rider · CLion

The JetBrains IDEs (Rider with C++ support, CLion) also recognise the folder as a CMake project and
read the preset as a profile.

1. Run `cmake -P bootstrap.cmake` in a terminal (§6); run it inside WSL to build there.
2. **File → Open** on the `quickstart/` folder.
3. **Settings → Build, Execution, Deployment → CMake** lists the preset `zlink` as a profile. Enable
   it. The toolchain is Visual Studio on Windows, or the WSL toolchain when building under WSL.
4. After the CMake load, run configurations `quickstart_server` and `quickstart_client` appear.
   Run `quickstart_server`, then `quickstart_client`, and check from a terminal.

    ```bash
    curl http://127.0.0.1:5083/hello/world
    ```

Stop with the IDE's Stop button.

## 8. What to check when the first run fails

| Symptom | What to check |
| --- | --- |
| `find_package` fails | Check that `cmake -P bootstrap.cmake` ended with `bootstrap complete` and that `.zlink/install/lib/cmake/zlink_framework/` exists. If you installed by hand, check that `CMAKE_PREFIX_PATH` points at the framework install prefix |
| The server requires a location store | Check that `set_object_role` is set to `none` |
| Startup fails | Check that both processes name the same mesh and that `routing_id` is set |
| A message does not serialize | Check that the message type carries `NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE` |
| A call ends with no target | Check that the receiving side registered that channel name in the server role, and that the two processes are connected as peers |

## 9. What to carry over

| File | Content |
|---|---|
| `CMakeLists.txt` | `find_package(zlink_framework CONFIG REQUIRED)` and linking `zlink::framework` |
| `Shared/messages.hpp` | `packet_name` and `NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE` |
| `Server/main.cpp` | `add_route_mesh` → `listen` → `set_object_role(none)`, `set_routing_id`, `set_advertise_host` → handler registration |
| `Client/main.cpp` | The client role, `peer_connections().connect(...)`, `request_to_channel(...)` |

## 10. What to read next

These two processes connect by writing each other's endpoint directly. Keeping the calling code
unchanged while servers are added or restarted at another address needs automatic connection, and
that is covered by [Location](guide/server/25-location.en.md).

- To go over the concepts first — [Core Concepts](guide/server/03-concepts.en.md)
- The path that calls by name — [Channel Messaging](guide/server/20-channel-messaging.en.md)
- State objects called by id — [Spot](guide/server/21-spot.en.md) · [Actor](guide/server/22-actor.en.md)
- To see a complete business flow — [Picking a Sample](guide/server/14-samples.en.md)
