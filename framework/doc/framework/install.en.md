# Installation

## :material-server: Framework packages { .zlink-band .band-server }

**C#/.NET · C++ · Java · Kotlin · Node/TypeScript** are supported. All five use the same
channel, Spot and Actor contracts, so nodes in one mesh call each other across languages.

| Item | Value |
|---|---|
| Supported platforms | linux-x64, linux-arm64, macos-arm64, windows-x64 (Windows ARM64 and Intel Mac unsupported) |
| Registries | nuget.org, Maven Central, npm, vcpkg/Conan plus GitHub Release |

**You install one host package.** That package includes the framework runtime and the Core
messaging engine. Each tab lists what it includes, and the optional packages you add when you
need them.

=== "C++"

    ```cmake
    find_package(zlink_framework CONFIG REQUIRED)
    target_link_libraries(app PRIVATE zlink::framework)
    ```

    | Included package | Role |
    |---|---|
    | `zlink::framework` | Framework contracts and runtime |
    | The `zlink` config | **The Core messaging engine** — located with a matching version |
    | The `zlink_cpp` config | Core's C++ binding — located with a matching version |
    | `zlink::http_client` | HTTP client |
    | `zlink::stream_connector` · `zlink::stream_connector_codecs` | The STREAM client surface |
    | `zlink::framework_provider_abstractions` | Provider extension points |

    One `find_package` line locates all of these, so Core and the binding need no lines of their
    own.

    | Optional target | When to add |
    |---|---|
    | `zlink::framework_locations_redis` | Using a Redis location store |
    | `zlink::framework_codec_messagepack` | Using the MessagePack serializer |
    | `zlink::framework_codec_protobuf` | Using Protobuf payloads with the Stream Connector. Server Framework includes Protobuf |
    | `zlink::stream_connector_throwing` | Receiving errors as exceptions |
    | `zlink::stream_e2e_client` | Writing e2e and performance scenario clients (included in the `zlink-stream-connector` package) |

    **Package layout.** The packages below are distributed through vcpkg and Conan and generated
    from the platform-specific prebuilt archives on GitHub Releases.

    | Package | CMake config | License | Contents |
    | --- | --- | --- | --- |
    | `zlink-stream-connector` | `zlink_stream_connector_cpp` | `Apache-2.0` | Stream Connector for external clients (`zlink::stream_connector`, `zlink::stream_connector_codecs`, `zlink::stream_connector_throwing`, `zlink::stream_e2e_client`) |
    | `zlink-framework` | `zlink_framework` | `Elastic-2.0 AND MPL-2.0 AND Apache-2.0` | Full server Framework (Core `zlink`, C++ binding `zlink_cpp`, `zlink::framework`, `zlink::http_client`, Stream Connector) |

    **Third-party packages the consumer provides.** Each recipe declares only the third-party
    packages below. On vcpkg, the `zlink-framework` port installs `zlink-stream-connector` as a
    dependency; on Conan, each package includes the ZLink files it needs directly.

    | Package | vcpkg port | Conan package | Required by |
    | --- | --- | --- | --- |
    | `nlohmann_json` | `nlohmann-json` | `nlohmann_json` | `zlink-stream-connector`, `zlink-framework` |
    | `OpenSSL` | `openssl` | `openssl` | `zlink-framework` |
    | `opentelemetry-cpp` | `opentelemetry-cpp` | `opentelemetry-cpp` | `zlink-framework` |
    | `protobuf` | `protobuf` | `protobuf` | `zlink-framework` |

    **Installing.** `zlink` is not in the official vcpkg registry or ConanCenter yet, so use the
    recipes from `zlink-cpp-examples` (`packages/vcpkg`,
    `packages/conan/zlink-stream-connector`, `packages/conan/zlink-framework`,
    `quickstart/conanfile.txt`). The same recipes are also published as the GitHub Release asset
    `zlink-framework-cpp-<version>-recipes.tar.gz`. During release,
    `.github/workflows/cpp-packages-check.yml` automatically verifies vcpkg and Conan install,
    build, and run steps across the supported platforms (`linux-x64`, `linux-arm64`, `macos-arm64`,
    `windows-x64`).

    Choose either vcpkg or Conan and use separate build folders so their CMake caches do not
    overlap. In Conan commands, `-s:a compiler.cppstd=17` builds third-party dependencies with
    C++17 while the consumer CMake sets C++20 via `target_compile_features(... PRIVATE cxx_std_20)`.
    On Windows, add `--config Release` to `cmake --build`.

    First clone the examples repository and enter `quickstart`.

    ```bash
    git clone https://github.com/zlinksystems/zlink-cpp-examples.git
    cd zlink-cpp-examples/quickstart
    ```

    **Option: vcpkg.**

    ```bash
    # Client only (Stream Connector) — build a separate client project
    vcpkg install zlink-stream-connector --overlay-ports=../packages/vcpkg
    cmake -S <client project> -B build-vcpkg-connector \
      -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
    cmake --build build-vcpkg-connector --parallel

    # Full server Framework (includes Core and C++ binding) — build quickstart
    vcpkg install zlink-framework --overlay-ports=../packages/vcpkg
    cmake -S . -B build-vcpkg \
      -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
    cmake --build build-vcpkg --parallel
    ```

    **Option: Conan.** Create the initial profile, then run the package commands you need. Use
    `conan install .` only inside `zlink-cpp-examples/quickstart`, whose `conanfile.txt` requests
    `zlink-framework/<version>`.

    ```bash
    conan profile detect

    # Client only (Stream Connector) — build a separate client project
    conan create ../packages/conan/zlink-stream-connector --build=missing -s:a compiler.cppstd=17
    conan install --requires="zlink-stream-connector/<version>" -g CMakeDeps -g CMakeToolchain \
      --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-connector
    cmake -S <client project> -B build-conan-connector \
      -DCMAKE_TOOLCHAIN_FILE=build-conan-connector/conan_toolchain.cmake -DCMAKE_BUILD_TYPE=Release
    cmake --build build-conan-connector --parallel

    # Full server Framework (includes Core and C++ binding) — build quickstart
    conan create ../packages/conan/zlink-framework --build=missing -s:a compiler.cppstd=17
    conan install . --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-framework
    cmake -S . -B build-conan-framework \
      -DCMAKE_TOOLCHAIN_FILE=build-conan-framework/conan_toolchain.cmake -DCMAKE_BUILD_TYPE=Release
    cmake --build build-conan-framework --parallel
    ```

    **Toolchain and runtime requirements for prebuilt archives.** The vcpkg and Conan packages
    and the platform-specific GitHub Release archive
    (`zlink-framework-cpp-<version>-<platform>.tar.gz`) install the same prebuilt libraries.
    Consumer toolchains must meet these requirements.

    | Platform | Requirement |
    | --- | --- |
    | Linux | glibc 2.38 or later and libstdc++ (Ubuntu 24.04 and Debian 13 are the first releases that provide both; Clang uses libstdc++ without `-stdlib=libc++`). **GCC 13 or later required**: the Conan recipe rejects GCC versions below 13 in `validate()` (`ConanInvalidConfiguration`). The installed header (`package_requirements.hpp`) emits a notice when `_GLIBCXX_RELEASE < 13`; Linux and macOS thresholds are derived from the published binaries |
    | macOS | Target macOS 15.0 or later (`CMAKE_OSX_DEPLOYMENT_TARGET`). Between 13.3 and below 15.0, a notice is emitted, but the application can run only on macOS 15.0 or later. Below 13.3, the build fails because the headers require `std::to_chars(double)` (including source builds). Apple Clang / Xcode 16.4 `libc++` requires `-fexperimental-library` for C++20 `stop_token`, which `zlink::framework` propagates as an `INTERFACE` option |
    | Windows | **MSVC `/MD` (dynamic CRT) Release required**. The vcpkg port (`portfile.cmake`) requires a dynamic library and dynamic CRT (`ONLY_DYNAMIC_LIBRARY ONLY_DYNAMIC_CRT`) and installs Release files only (`VCPKG_BUILD_TYPE release`). At consumer compile time, the installed header (`package_requirements.hpp`) rejects Debug CRTs (`/MDd`, `/MTd`) and `_ITERATOR_DEBUG_LEVEL != 0` with an error and emits a notice for `/MT`. The Conan recipe (`conanfile.py`) checks `runtime == "dynamic"` and `runtime_type == "Release"` directly, rejecting both `/MT` and Debug CRTs. Unpack the archive into a folder with a short path such as `C:\zlink` (MSVC 259-character path limit, `C1083`) |

    In an IDE, pick a preset from `CMakePresets.json`: `vs2022` for Visual Studio,
    `windows-ninja`, `linux-ninja` or `macos-ninja` for Rider, VS Code and CLion. A C++20
    compiler is required, and the full procedure is covered by the
    [quickstart](cpp/quickstart.en.md).

=== "C#/.NET"

    ```bash
    dotnet add package Zlink.Framework.AspNetCore
    ```

    | Included package | Role |
    |---|---|
    | `Zlink.Framework` | Framework contracts and runtime |
    | `Zlink` | **The Core messaging engine's `.NET` binding** |
    | `Zlink.Framework.Contracts` | Codec interfaces and framework exceptions |
    | `Zlink.Framework.Provider.Abstractions` | Provider extension points |
    | `Zlink.Stream.Connector` | The STREAM client surface |
    | `Zlink.HttpClient` | HTTP client |
    | `Microsoft.Extensions.DependencyInjection.Abstractions` · `.Logging.Abstractions` · `.Hosting.Abstractions` · `.Diagnostics.HealthChecks` | DI, logging, host lifecycle, health checks |

    | Optional package | When to add |
    |---|---|
    | `Zlink.Framework.Locations.Redis` | Using a Redis location store |
    | `Zlink.Framework.Locations.Postgresql` | Using a PostgreSQL location store |
    | `Zlink.Framework.Codecs.MessagePack` | In place of the default JSON codec |

    A host that is not ASP.NET Core installs `Zlink.Framework` and starts the host in code. The
    runtime requires .NET 8 or later, and the path to a first run is covered by the
    [quickstart](dotnet/quickstart.en.md).

=== "Java"

    ```kotlin
    implementation("systems.zlink:zlink-framework-spring-boot-starter:0.36.0")
    ```

    | Included package | Role |
    |---|---|
    | `zlink-framework-core` | Framework contracts and runtime |
    | `systems.zlink:zlink` | **The Core messaging engine's Java binding** |
    | `zlink-framework-provider-abstractions` | Provider extension points |
    | `zlink-http-client` | HTTP client |
    | `io.netty:netty-buffer` · `com.fasterxml.jackson.core:jackson-databind` | Buffers and JSON |
    | `org.lz4:lz4-java` · `org.slf4j:slf4j-api` | Compression and logging |
    | `spring-boot-autoconfigure` · `spring-context` · `spring-boot-actuator` | DI, lifecycle, health checks |

    | Optional artifact | When to add |
    |---|---|
    | `zlink-framework-locations-etcd` | Using the etcd (Location server) location store |
    | `zlink-framework-codec-msgpack` | To use MessagePack payloads on the server |
    | `zlink-stream-connector` | When the server is also a STREAM client |
    | `zlink-framework-testkit` | Starting the runtime inside tests |

    Message-flow records are delivered to an SLF4J provider. To view them through JUL,
    configure an SLF4J-to-JUL binding such as `slf4j-jdk14`.

    All of them are in the `systems.zlink` group. The runtime requires JDK 25 or later, and the
    path to a first run is covered by the [quickstart](java/quickstart.en.md).

=== "Kotlin"

    ```kotlin
    implementation("systems.zlink:zlink-framework-spring-boot-starter:0.36.0")
    implementation("systems.zlink:zlink-framework-kotlin:0.36.0")
    ```

    | Included package | Role |
    |---|---|
    | `zlink-framework-core` | Framework contracts and runtime |
    | `systems.zlink:zlink` | **The Core messaging engine's Java binding** |
    | `zlink-framework-provider-abstractions` | Provider extension points |
    | `zlink-http-client` | HTTP client |
    | `zlink-stream-connector` | The STREAM client surface |
    | `io.netty:netty-buffer` · `com.fasterxml.jackson.core:jackson-databind` | Buffers and JSON |
    | `org.lz4:lz4-java` · `org.slf4j:slf4j-api` | Compression and logging |
    | `spring-boot-autoconfigure` · `spring-context` · `spring-boot-actuator` | DI, lifecycle, health checks |
    | `kotlinx-coroutines-core` · `kotlinx-coroutines-jdk8` | The suspend-function boundary |
    | `jackson-module-kotlin` | Handles Kotlin data classes as JSON |

    | Optional artifact | When to add |
    |---|---|
    | `zlink-framework-locations-etcd` | Using the etcd (Location server) location store |
    | `zlink-framework-codec-msgpack` | To use MessagePack payloads on the server |
    | `zlink-framework-testkit` | Starting the runtime inside tests |
    | `zlink-http-client-kotlin` | Calling the HTTP client from coroutines |

    Apart from `zlink-http-client-kotlin`, the optional artifacts are the same as Java's. The
    runtime requires the same JDK 25 or later, and the path to a first run is covered by the
    [quickstart](kotlin/quickstart.en.md).

=== "Node/TypeScript"

    ```bash
    npm install @zlink-systems/nestjs
    ```

    | Included package | Role |
    |---|---|
    | `@zlink-systems/framework` | Framework contracts and runtime |
    | `@zlink-systems/zlink` | **The Core messaging engine's Node binding** |
    | `@zlink-systems/stream-wire` | The STREAM wire layer |
    | `@zlink-systems/http-client` | HTTP client |
    | `@opentelemetry/api` · `@opentelemetry/api-logs` | Observation |
    | `@nestjs/common` · `reflect-metadata` · `rxjs` | DI and module registration |

    | Optional package | When to add |
    |---|---|
    | `@zlink-systems/framework-locations-etcd` | Using the etcd (Location server) location store |
    | `@zlink-systems/framework-codec-msgpack` | In place of the default JSON codec |
    | `@zlink-systems/stream-connector` | When the server is also a STREAM client |

    A server that does not use NestJS, Express for instance, installs
    `@zlink-systems/framework` and starts the host in code. The runtime requires Node.js 22 or
    later, and the path to a first run is covered by the [quickstart](node/quickstart.en.md).

## :material-gamepad-variant: Client stream connector {#client-stream-connector .zlink-band .band-client}

Which connector to install is decided by the **engine and build target**, not by the language.
As a single rule — **anything built for the web (browser or WASM) uses the TypeScript
connector, whatever the language**, because no language opens an OS socket inside the browser
sandbox.

=== "Unity"

    | Build | Connector | Install |
    |---|---|---|
    | Native | `.NET` | `dotnet add package Zlink.Stream.Connector` |
    | WebGL | TypeScript | `com.zlink.stream-connector.webgl` UPM package |

    A native build uses the `.NET` connector package as it is. There is no Unity-specific
    package.

    A WebGL build installs through **Add package from git URL** in the Package Manager. Without a
    pinned tag the browser bundle drifts from the server version.

    ```
    https://github.com/zlinksystems/zlink.git?path=framework/languages/unity/com.zlink.stream-connector.webgl#framework-node/v0.36.0
    ```

    The UPM adapter carries the npm package's browser bundle and provides only the jslib and C#
    call boundary. **Its C# surface is the same as the native package's.** Both builds are
    covered by [Unity native](dotnet/guide/stream-connector/08-unity.en.md) and
    [Unity WebGL](node/guide/stream-connector/09-unity-webgl.en.md).

=== "Unreal"

    The C++ connector's Unreal plugin is compiled into the project as source. There is no web
    build target.

    | Artifact | Distribution |
    |---|---|
    | `zlink-unreal-stream-connector` | Source plugin |

    The plugin is an adapter built on `zlink::stream_connector` and
    `zlink::stream_connector_codecs`, and it comes out of the C++ connector build. The
    procedure is covered by the
    [engine adapter guide](cpp/guide/stream-connector/09-engine-adapters.en.md).

=== "Godot"

    | Build | Connector | Artifact |
    |---|---|---|
    | GDExtension (C++) | C++ | `zlink-godot-stream-connector` source GDExtension |
    | Godot C# | `.NET` | `Zlink.Stream.Connector` (NuGet) |
    | Godot Web | TypeScript | `@zlink-systems/stream-connector` (npm) |

    The GDExtension comes out of the C++ connector build. Godot C# uses the `.NET` connector
    package as it is. The procedures are covered by
    [Godot C#](dotnet/guide/stream-connector/09-godot-csharp.en.md) and the
    [engine adapter guide](cpp/guide/stream-connector/09-engine-adapters.en.md).

=== "Cocos"

    | Build | Connector | Artifact |
    |---|---|---|
    | Axmol (native) | C++ | `zlink-axmol-connector` source package |
    | Cocos Creator web | TypeScript | `@zlink-systems/stream-connector` (npm) |

    The Axmol adapter comes out of the C++ connector build. The procedure is covered by the
    [engine adapter guide](cpp/guide/stream-connector/09-engine-adapters.en.md).

=== "Web"

    The targets are browser web clients and WASM builds. Cocos Creator web, Godot Web and Unity
    WebGL share the same package root.

    ```bash
    npm install @zlink-systems/stream-connector
    ```

    | Package | Role |
    |---|---|
    | `@zlink-systems/stream-connector` | The connector itself. **Required** |
    | `@zlink-systems/stream-wire` | The wire layer, **included** by the connector |
    | `@zlink-systems/framework-codec-msgpack` | In place of the default JSON codec; it ships a separate browser entry point |

    **Browser targets accept `ws` and `wss` only.** A `tcp://` or `tls://` endpoint fails
    immediately as a configuration error. The procedure is covered by the
    [browser guide](node/guide/stream-connector/08-browser.en.md).

=== "e2e and tooling"

    Clients that connect without an engine: scenario tests, performance measurement, and
    operational tools.

    | Language | Package | Registry |
    |---|---|---|
    | `.NET` | `Zlink.Stream.Connector` | nuget.org |
    | C++ | `zlink::stream_e2e_client` — scenario helper target included in the `zlink-stream-connector` package | vcpkg · Conan · source |
    | Java · Kotlin | `systems.zlink:zlink-stream-connector:0.36.0` | Maven Central |
    | Node.js | `@zlink-systems/stream-connector` | npm |

    Only C++ has a dedicated target. `zlink::stream_e2e_client` adds scenario-writing helpers on
    top of `zlink::stream_connector`; the other languages do the same work with the connector
    package alone.

    The Java module is independent of the server framework, so clients without Spring Boot use
    it too. A Kotlin client that wants the coroutine surface adds `zlink-framework-kotlin`,
    which also includes `zlink-framework-core`.
