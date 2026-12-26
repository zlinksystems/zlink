# 설치

## :material-server: Framework 패키지 { .zlink-band .band-server }

**C#/.NET · C++ · Java · Kotlin · Node/TypeScript** 다섯 언어를 지원한다. 다섯 모두 같은
channel·Spot·Actor 계약을 사용하므로, 한 mesh 안에서 언어가 달라도 서로 호출한다.

| 항목 | 값 |
|---|---|
| 지원 플랫폼 | linux-x64, linux-arm64, macos-arm64, windows-x64 (Windows ARM64·Intel Mac 미지원) |
| 패키지 저장소 | nuget.org, Maven Central, npm, vcpkg/Conan + GitHub Release |

**설치하는 것은 host 패키지 하나다.** 그 하나가 framework runtime과 Core 메시징 엔진을
포함한다. 각 탭에 그 포함 목록과 선택 패키지가 있다.

=== "C++"

    ```cmake
    find_package(zlink_framework CONFIG REQUIRED)
    target_link_libraries(app PRIVATE zlink::framework)
    ```

    | 포함 패키지 | 역할 |
    |---|---|
    | `zlink::framework` | framework 계약과 runtime |
    | config `zlink` | **Core 메시징 엔진** — 버전 일치 조건으로 함께 찾는다 |
    | config `zlink_cpp` | Core의 C++ binding — 버전 일치 조건으로 함께 찾는다 |
    | `zlink::http_client` | HTTP client |
    | `zlink::stream_connector` · `zlink::stream_connector_codecs` | STREAM client 표면 |
    | `zlink::framework_provider_abstractions` | provider 확장점 |

    `find_package` 한 줄이 위를 모두 찾으므로 Core와 binding을 따로 적지 않는다.

    | 선택 타깃 | 추가하는 경우 |
    |---|---|
    | `zlink::framework_locations_redis` | Redis location store를 사용할 때 |
    | `zlink::framework_codec_messagepack` | MessagePack serializer를 사용할 때 |
    | `zlink::framework_codec_protobuf` | Stream Connector에서 Protobuf payload를 사용할 때. 서버 Framework에는 Protobuf가 내장되어 있다 |
    | `zlink::stream_connector_throwing` | 오류를 예외로 받을 때 |
    | `zlink::stream_e2e_client` | e2e·성능 시나리오 client를 작성할 때 (`zlink-stream-connector` 패키지에 포함) |

    **패키지 구성.** vcpkg와 Conan으로 다음 패키지를 배포하며, 모두 출시 시 GitHub Release의
    플랫폼별 prebuilt 아카이브에서 생성된다.

    | 패키지 | CMake config | 라이선스 | 포함 범위 |
    | --- | --- | --- | --- |
    | `zlink-stream-connector` | `zlink_stream_connector_cpp` | `Apache-2.0` | 외부 client용 Stream Connector (`zlink::stream_connector`, `zlink::stream_connector_codecs`, `zlink::stream_connector_throwing`, `zlink::stream_e2e_client`) |
    | `zlink-framework` | `zlink_framework` | `Elastic-2.0 AND MPL-2.0 AND Apache-2.0` | 서버·Framework 전체 (Core `zlink`, C++ binding `zlink_cpp`, `zlink::framework`, `zlink::http_client`, Stream Connector) |

    **소비자가 갖추는 서드파티.** 각 레시피는 다음 서드파티 패키지만 의존성으로 선언한다.
    vcpkg에서는 `zlink-framework` 포트가 `zlink-stream-connector` 포트를 함께 설치하고,
    Conan에서는 각 패키지가 필요한 ZLink 파일을 직접 포함한다.

    | 패키지 | vcpkg 포트 | Conan 패키지 | 요구하는 ZLink 패키지 |
    | --- | --- | --- | --- |
    | `nlohmann_json` | `nlohmann-json` | `nlohmann_json` | `zlink-stream-connector`, `zlink-framework` |
    | `OpenSSL` | `openssl` | `openssl` | `zlink-framework` |
    | `opentelemetry-cpp` | `opentelemetry-cpp` | `opentelemetry-cpp` | `zlink-framework` |
    | `protobuf` | `protobuf` | `protobuf` | `zlink-framework` |

    **설치.** `zlink`는 아직 공식 vcpkg 레지스트리와 ConanCenter에 없으므로
    `zlink-cpp-examples` 저장소의 레시피(`packages/vcpkg`,
    `packages/conan/zlink-stream-connector`, `packages/conan/zlink-framework`,
    `quickstart/conanfile.txt`)를 사용한다. 같은 레시피를 GitHub Release 자산인
    `zlink-framework-cpp-<version>-recipes.tar.gz`에서도 받을 수 있다. 출시 시
    `.github/workflows/cpp-packages-check.yml`이 지원 플랫폼(`linux-x64`, `linux-arm64`,
    `macos-arm64`, `windows-x64`)에서 vcpkg와 Conan 설치·빌드·실행을 자동 검증한다.

    vcpkg와 Conan 중 하나를 선택해 실행한다. 빌드 폴더를 섞지 않도록 경로별로 별도 폴더를
    지정한다. Conan 명령의 `-s:a compiler.cppstd=17`은 서드파티 의존성을 C++17로 빌드하는
    설정이며, 소비자 CMake가 `target_compile_features(... PRIVATE cxx_std_20)`으로 C++20을
    지정한다. Windows에서 `cmake --build`에는 `--config Release`를 붙인다.

    먼저 예제 저장소를 받고 `quickstart`로 이동한다.

    ```bash
    git clone https://github.com/zlinksystems/zlink-cpp-examples.git
    cd zlink-cpp-examples/quickstart
    ```

    **선택: vcpkg.**

    ```bash
    # client 전용 (Stream Connector) — 별도 client 프로젝트에서 빌드한다
    vcpkg install zlink-stream-connector --overlay-ports=../packages/vcpkg
    cmake -S <client 프로젝트> -B build-vcpkg-connector \
      -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
    cmake --build build-vcpkg-connector --parallel

    # 서버·Framework 전체 (Core, C++ binding 포함) — quickstart를 빌드한다
    vcpkg install zlink-framework --overlay-ports=../packages/vcpkg
    cmake -S . -B build-vcpkg \
      -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
    cmake --build build-vcpkg --parallel
    ```

    **선택: Conan.** 초기 profile을 생성한 뒤 필요한 패키지만 실행한다. `conan install .`은
    `zlink-framework/<version>`이 적힌 `zlink-cpp-examples/quickstart`에서 Framework를 설치할 때
    사용한다.

    ```bash
    conan profile detect

    # client 전용 (Stream Connector) — 별도 client 프로젝트에서 빌드한다
    conan create ../packages/conan/zlink-stream-connector --build=missing -s:a compiler.cppstd=17
    conan install --requires="zlink-stream-connector/<version>" -g CMakeDeps -g CMakeToolchain \
      --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-connector
    cmake -S <client 프로젝트> -B build-conan-connector \
      -DCMAKE_TOOLCHAIN_FILE=build-conan-connector/conan_toolchain.cmake -DCMAKE_BUILD_TYPE=Release
    cmake --build build-conan-connector --parallel

    # 서버·Framework 전체 (Core, C++ binding 포함) — quickstart를 빌드한다
    conan create ../packages/conan/zlink-framework --build=missing -s:a compiler.cppstd=17
    conan install . --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-framework
    cmake -S . -B build-conan-framework \
      -DCMAKE_TOOLCHAIN_FILE=build-conan-framework/conan_toolchain.cmake -DCMAKE_BUILD_TYPE=Release
    cmake --build build-conan-framework --parallel
    ```

    **prebuilt 묶음의 툴체인·런타임 제약.** vcpkg·Conan 패키지와 GitHub Release의
    플랫폼별 묶음(`zlink-framework-cpp-<version>-<플랫폼>.tar.gz`)은 모두 같은 prebuilt
    라이브러리를 설치한다. 소비자 도구는 다음 조건을 충족해야 한다.

    | 플랫폼 | 조건 |
    | --- | --- |
    | Linux | glibc 2.38 이상과 libstdc++(Ubuntu 24.04·Debian 13부터 충족, Clang도 `-stdlib=libc++` 없이 libstdc++ 사용). **GCC 13 이상 필수**: Conan 레시피는 `validate()`에서 GCC 13 미만을 거부한다(`ConanInvalidConfiguration`). 설치된 헤더(`package_requirements.hpp`)는 `_GLIBCXX_RELEASE < 13`에서 경고를 출력하며, Linux·macOS 임계값은 배포 바이너리에서 산출한다 |
    | macOS | macOS 15.0 이상 대상(`CMAKE_OSX_DEPLOYMENT_TARGET`). 13.3 이상 15.0 미만이면 경고만 출력하며 실행은 macOS 15.0 이상에서만 가능하다. 헤더가 `std::to_chars(double)`를 쓰므로 13.3 미만은 실패한다(소스 빌드 포함). Apple Clang / Xcode 16.4의 `libc++`는 C++20 `stop_token`에 `-fexperimental-library`가 필요하며 `zlink::framework`가 이를 `INTERFACE` 옵션으로 전달한다 |
    | Windows | **MSVC `/MD`(dynamic CRT) Release 필수**. vcpkg 포트(`portfile.cmake`)는 동적 라이브러리·동적 CRT(`ONLY_DYNAMIC_LIBRARY ONLY_DYNAMIC_CRT`)를 요구하고 Release 파일만 설치한다(`VCPKG_BUILD_TYPE release`). 소비자 컴파일 시 설치된 헤더(`package_requirements.hpp`)가 Debug CRT(`/MDd`, `/MTd`)와 `_ITERATOR_DEBUG_LEVEL != 0`을 오류로 거부하고 `/MT`에는 경고를 출력한다. Conan 레시피(`conanfile.py`)는 `runtime == "dynamic"`과 `runtime_type == "Release"`를 직접 검사해 `/MT`와 Debug CRT를 모두 거부한다. 묶음은 `C:\zlink`처럼 경로가 짧은 폴더에 푼다(MSVC 259자 경로 한계 `C1083`) |

    IDE에서는 `CMakePresets.json`의 preset을 선택한다. Visual Studio는 `vs2022`, Rider·VS
    Code·CLion은 `windows-ninja`·`linux-ninja`·`macos-ninja`다. C++20 컴파일러가 필요하며,
    전체 절차는 [퀵스타트](cpp/quickstart.ko.md)가 다룬다.

=== "C#/.NET"

    ```bash
    dotnet add package Zlink.Framework.AspNetCore
    ```

    | 포함 패키지 | 역할 |
    |---|---|
    | `Zlink.Framework` | framework 계약과 runtime |
    | `Zlink` | **Core 메시징 엔진의 `.NET` binding** |
    | `Zlink.Framework.Contracts` | codec 인터페이스와 framework 예외 |
    | `Zlink.Framework.Provider.Abstractions` | provider 확장점 |
    | `Zlink.Stream.Connector` | STREAM client 표면 |
    | `Zlink.HttpClient` | HTTP client |
    | `Microsoft.Extensions.DependencyInjection.Abstractions` · `.Logging.Abstractions` · `.Hosting.Abstractions` · `.Diagnostics.HealthChecks` | DI·로깅·host 수명주기·health check |

    | 선택 패키지 | 추가하는 경우 |
    |---|---|
    | `Zlink.Framework.Locations.Redis` | Redis location store를 사용할 때 |
    | `Zlink.Framework.Locations.Postgresql` | PostgreSQL location store를 사용할 때 |
    | `Zlink.Framework.Codecs.MessagePack` | 기본 JSON codec 대신 사용할 때 |

    ASP.NET Core host가 아니면 `Zlink.Framework`를 설치하고 host를 코드에서 직접 시작한다.
    런타임은 .NET 8 이상이 필요하며, 첫 실행까지의 절차는
    [퀵스타트](dotnet/quickstart.ko.md)가 다룬다.

=== "Java"

    ```kotlin
    implementation("systems.zlink:zlink-framework-spring-boot-starter:0.36.0")
    ```

    | 포함 패키지 | 역할 |
    |---|---|
    | `zlink-framework-core` | framework 계약과 runtime |
    | `systems.zlink:zlink` | **Core 메시징 엔진의 Java binding** |
    | `zlink-framework-provider-abstractions` | provider 확장점 |
    | `zlink-http-client` | HTTP client |
    | `io.netty:netty-buffer` · `com.fasterxml.jackson.core:jackson-databind` | 버퍼와 JSON |
    | `org.lz4:lz4-java` · `org.slf4j:slf4j-api` | 압축과 로깅 |
    | `spring-boot-autoconfigure` · `spring-context` · `spring-boot-actuator` | DI·수명주기·health check |

    | 선택 아티팩트 | 추가하는 경우 |
    |---|---|
    | `zlink-framework-locations-etcd` | etcd(Location 서버) location store를 사용할 때 |
    | `zlink-framework-codec-msgpack` | MessagePack payload를 서버에서 사용할 때 |
    | `zlink-stream-connector` | 서버가 STREAM client도 될 때 |
    | `zlink-framework-testkit` | 테스트에서 runtime을 띄울 때 |

    Message-flow 기록은 SLF4J provider로 전달된다. JUL로 보려면
    `slf4j-jdk14` 등의 SLF4J→JUL binding을 구성한다.

    전부 `systems.zlink` group이다. 런타임은 JDK 25 이상이 필요하며, 첫 실행까지의 절차는
    [퀵스타트](java/quickstart.ko.md)가 다룬다.

=== "Kotlin"

    ```kotlin
    implementation("systems.zlink:zlink-framework-spring-boot-starter:0.36.0")
    implementation("systems.zlink:zlink-framework-kotlin:0.36.0")
    ```

    | 포함 패키지 | 역할 |
    |---|---|
    | `zlink-framework-core` | framework 계약과 runtime |
    | `systems.zlink:zlink` | **Core 메시징 엔진의 Java binding** |
    | `zlink-framework-provider-abstractions` | provider 확장점 |
    | `zlink-http-client` | HTTP client |
    | `zlink-stream-connector` | STREAM client 표면 |
    | `io.netty:netty-buffer` · `com.fasterxml.jackson.core:jackson-databind` | 버퍼와 JSON |
    | `org.lz4:lz4-java` · `org.slf4j:slf4j-api` | 압축과 로깅 |
    | `spring-boot-autoconfigure` · `spring-context` · `spring-boot-actuator` | DI·수명주기·health check |
    | `kotlinx-coroutines-core` · `kotlinx-coroutines-jdk8` | suspend 함수 경계 |
    | `jackson-module-kotlin` | Kotlin data class를 JSON으로 다룬다 |

    | 선택 아티팩트 | 추가하는 경우 |
    |---|---|
    | `zlink-framework-locations-etcd` | etcd(Location 서버) location store를 사용할 때 |
    | `zlink-framework-codec-msgpack` | MessagePack payload를 서버에서 사용할 때 |
    | `zlink-framework-testkit` | 테스트에서 runtime을 띄울 때 |
    | `zlink-http-client-kotlin` | HTTP client를 coroutine으로 호출할 때 |

    선택 아티팩트는 `zlink-http-client-kotlin`을 빼면 Java와 같다. 런타임도 Java와 같은 JDK 25
    이상이 필요하며, 첫 실행까지의 절차는 [퀵스타트](kotlin/quickstart.ko.md)가 다룬다.

=== "Node/TypeScript"

    ```bash
    npm install @zlink-systems/nestjs
    ```

    | 포함 패키지 | 역할 |
    |---|---|
    | `@zlink-systems/framework` | framework 계약과 runtime |
    | `@zlink-systems/zlink` | **Core 메시징 엔진의 Node binding** |
    | `@zlink-systems/stream-wire` | STREAM wire 계층 |
    | `@zlink-systems/http-client` | HTTP client |
    | `@opentelemetry/api` · `@opentelemetry/api-logs` | 관측 |
    | `@nestjs/common` · `reflect-metadata` · `rxjs` | DI·모듈 등록 |

    | 선택 패키지 | 추가하는 경우 |
    |---|---|
    | `@zlink-systems/framework-locations-etcd` | etcd(Location 서버) location store를 사용할 때 |
    | `@zlink-systems/framework-codec-msgpack` | 기본 JSON codec 대신 사용할 때 |
    | `@zlink-systems/stream-connector` | 서버가 STREAM client도 될 때 |

    NestJS를 사용하지 않는 서버(Express 등)는 `@zlink-systems/framework`를 설치하고 host를
    코드에서 직접 시작한다. 런타임은 Node.js 22 이상이 필요하며, 첫 실행까지의 절차는
    [퀵스타트](node/quickstart.ko.md)가 다룬다.

## :material-gamepad-variant: Client stream connector {#client-stream-connector .zlink-band .band-client}

어느 connector를 설치하는지는 언어가 아니라 **엔진과 빌드 타깃**이 정한다. 규칙 하나로
줄이면 — **웹(브라우저·WASM)으로 빌드하는 순간 언어와 무관하게 TypeScript connector를
사용한다.** 브라우저 샌드박스에서는 어느 언어도 OS 소켓을 열지 못하기 때문이다.

=== "Unity"

    | 빌드 | connector | 설치 |
    |---|---|---|
    | 네이티브 | `.NET` | `dotnet add package Zlink.Stream.Connector` |
    | WebGL | TypeScript | `com.zlink.stream-connector.webgl` UPM 패키지 |

    네이티브 빌드는 `.NET` connector 패키지를 그대로 사용한다. Unity 전용 패키지는 없다.

    WebGL 빌드는 Package Manager의 **Add package from git URL**에 아래를 넣어 설치한다.
    태그를 고정하지 않으면 browser bundle과 서버 버전이 어긋난다.

    ```
    https://github.com/zlinksystems/zlink.git?path=framework/languages/unity/com.zlink.stream-connector.webgl#framework-node/v0.36.0
    ```

    UPM 어댑터는 npm 패키지의 browser bundle을 담고 jslib·C# 호출 경계만 제공한다. **C# 표면은
    네이티브 패키지와 같다.** 두 빌드의 절차는
    [Unity 네이티브](dotnet/guide/stream-connector/08-unity.ko.md)와
    [Unity WebGL](node/guide/stream-connector/09-unity-webgl.ko.md)이 다룬다.

=== "Unreal"

    C++ connector의 Unreal plugin을 source로 편입한다. 웹 빌드 대상이 아니다.

    | 산출물 | 배포 |
    |---|---|
    | `zlink-unreal-stream-connector` | source plugin |

    plugin은 `zlink::stream_connector`와 `zlink::stream_connector_codecs` 위에 구성되는
    어댑터이고, C++ connector를 빌드하면 함께 나온다. 절차는
    [engine adapter 가이드](cpp/guide/stream-connector/09-engine-adapters.ko.md)가 다룬다.

=== "Godot"

    | 빌드 | connector | 산출물 |
    |---|---|---|
    | GDExtension(C++) | C++ | `zlink-godot-stream-connector` source GDExtension |
    | Godot C# | `.NET` | `Zlink.Stream.Connector` (NuGet) |
    | Godot Web | TypeScript | `@zlink-systems/stream-connector` (npm) |

    GDExtension은 C++ connector를 빌드하면 함께 나온다. Godot C#은 `.NET` connector 패키지를 그대로 사용한다. 절차는
    [Godot C#](dotnet/guide/stream-connector/09-godot-csharp.ko.md)과
    [engine adapter 가이드](cpp/guide/stream-connector/09-engine-adapters.ko.md)가 다룬다.

=== "Cocos"

    | 빌드 | connector | 산출물 |
    |---|---|---|
    | Axmol(네이티브) | C++ | `zlink-axmol-connector` source package |
    | Cocos Creator web | TypeScript | `@zlink-systems/stream-connector` (npm) |

    Axmol 어댑터는 C++ connector를 빌드하면 함께 나온다. 절차는
    [engine adapter 가이드](cpp/guide/stream-connector/09-engine-adapters.ko.md)가 다룬다.

=== "웹"

    브라우저 web client와 WASM 빌드가 대상이다. Cocos Creator web·Godot Web·Unity WebGL도
    같은 package root를 사용한다.

    ```bash
    npm install @zlink-systems/stream-connector
    ```

    | 패키지 | 역할 |
    |---|---|
    | `@zlink-systems/stream-connector` | connector 본체. **필수** |
    | `@zlink-systems/stream-wire` | wire 계층. connector가 **포함한다** |
    | `@zlink-systems/framework-codec-msgpack` | 기본 JSON codec 대신 사용할 때. browser 진입점을 따로 낸다 |

    **브라우저 계열은 `ws`·`wss`만 사용한다.** `tcp://`·`tls://` endpoint를 받으면 구성 오류로
    즉시 실패한다. 절차는
    [브라우저 가이드](node/guide/stream-connector/08-browser.ko.md)가 다룬다.

=== "e2e·도구"

    엔진 없이 접속하는 client다. 시나리오 테스트, 성능 측정, 운영 도구가 여기에 해당한다.

    | 언어 | 패키지 | 저장소 |
    |---|---|---|
    | `.NET` | `Zlink.Stream.Connector` | nuget.org |
    | C++ | `zlink::stream_e2e_client` — `zlink-stream-connector` 패키지에 포함된 시나리오 helper 타깃 | vcpkg · Conan · source |
    | Java · Kotlin | `systems.zlink:zlink-stream-connector:0.36.0` | Maven Central |
    | Node.js | `@zlink-systems/stream-connector` | npm |

    C++만 전용 타깃을 둔다. `zlink::stream_e2e_client`는 `zlink::stream_connector`에 시나리오
    작성용 helper를 추가한 타깃이고, 나머지 언어는 connector 패키지 하나로 같은 일을 한다.

    Java 모듈은 서버 framework와 독립이라 Spring Boot가 없는 client에서도 사용한다. Kotlin에서
    coroutine 표면이 필요하면 `zlink-framework-kotlin`을 추가하는데, 이 아티팩트는
    `zlink-framework-core`도 포함한다.
