# 패키징

[← 엔진 어댑터](09-engine-adapters.ko.md) | [목차](INDEX.ko.md) | [다음: 성능 테스트 →](11-performance.ko.md)

---

## 배포 단위

vcpkg와 Conan으로 `zlink-stream-connector`와 `zlink-framework` 패키지를 배포한다.
`zlink::stream_e2e_client`는 별도 패키지가 아니라 `zlink-stream-connector` 안에 포함된
CMake interface target이다.

| 산출물 | vcpkg 패키지 명 | Conan 패키지 명 | 배포 형식 |
|--------|----------------|----------------|-----------|
| Stream Connector (client 전용) | `zlink-stream-connector` | `zlink-stream-connector` | vcpkg, Conan, GitHub Release prebuilt |
| Framework 전체 (Core·C++ binding·Stream Connector 포함) | `zlink-framework` | `zlink-framework` | vcpkg, Conan, GitHub Release prebuilt |
| Unreal plugin | — | — | source plugin + generated ThirdParty package |
| Godot adapter | — | — | source GDExtension |
| Axmol adapter | — | — | source package |

---

## 레시피 출처

vcpkg overlay port와 Conan recipe는 `zlink-cpp-examples` 저장소의 다음 경로와 GitHub Release
자산 `zlink-framework-cpp-<version>-recipes.tar.gz`로 제공된다.

- `packages/vcpkg` (`zlink-stream-connector`, `zlink-framework`)
- `packages/conan/zlink-stream-connector`
- `packages/conan/zlink-framework`
- `quickstart/conanfile.txt`

출시 시 `.github/workflows/cpp-packages-check.yml`이 지원 플랫폼(`linux-x64`, `linux-arm64`,
`macos-arm64`, `windows-x64`)에서 vcpkg와 Conan으로 설치·빌드·실행을 자동 검증한다.

---

## vcpkg

### 설치

`vcpkg install` 실행 시 `--overlay-ports`에 `zlink-cpp-examples/packages/vcpkg` 경로를
반드시 지정한다(`zlink-cpp-examples/quickstart`에서는 `--overlay-ports=../packages/vcpkg`,
다른 위치에서는 해당 경로에 맞춰 지정).

```bash
# client 전용 (Stream Connector)
vcpkg install zlink-stream-connector --overlay-ports=<zlink-cpp-examples>/packages/vcpkg

# 서버·Framework 전체 (Core, C++ binding, Stream Connector 포함)
vcpkg install zlink-framework --overlay-ports=<zlink-cpp-examples>/packages/vcpkg
```

`zlink-stream-connector`만 설치한 경우 `zlink-cpp-examples/quickstart`는 `zlink_framework`를
요구하므로 그곳에서 `cmake -S .`를 실행하지 않는다. `find_package(zlink_stream_connector_cpp
CONFIG REQUIRED)`를 쓰는 별도 client 프로젝트에서 구성하고 빌드한다. Windows에서는
`cmake --build`에 `--config Release`를 붙인다.

```bash
cmake -S <client 프로젝트> -B build-vcpkg-connector \
  -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
cmake --build build-vcpkg-connector --parallel
```

`zlink-framework`를 설치했다면 `zlink-cpp-examples/quickstart`를 별도 빌드 폴더로 구성하고
빌드할 수 있다.

```bash
cmake -S <zlink-cpp-examples>/quickstart -B build-vcpkg-framework \
  -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
cmake --build build-vcpkg-framework --parallel
```

### CMakeLists.txt

```cmake
find_package(zlink_stream_connector_cpp CONFIG REQUIRED)

target_link_libraries(my_game PRIVATE zlink::stream_connector)
```

---

## Conan

### 설치

`-s:a compiler.cppstd=17`은 서드파티 의존성을 C++17로 빌드하는 설정이며, 소비자 CMake가
`target_compile_features(... PRIVATE cxx_std_20)`으로 C++20을 지정한다. Windows에서는
`cmake --build`에 `--config Release`를 붙인다. `conan create`는 `zlink-cpp-examples/quickstart`에서
`../packages/conan/...`을 지정하거나 `zlink-cpp-examples/packages/conan/...` 경로를 직접 지정한다.

**client 전용 (`zlink-stream-connector`).** `zlink-stream-connector/<version>`을 담은
`conanfile.txt`를 쓰는 별도 client 프로젝트에서 실행하거나
`--requires="zlink-stream-connector/<version>"`을 사용한다.
`zlink-cpp-examples/quickstart/conanfile.txt`에는 `zlink-framework/<version>`이 적혀 있으므로
커넥터만 설치할 때 `quickstart`에서 `conan install .`을 실행하지 않는다.

```bash
conan profile detect
conan create <zlink-cpp-examples>/packages/conan/zlink-stream-connector \
  --build=missing -s:a compiler.cppstd=17
conan install --requires="zlink-stream-connector/<version>" -g CMakeDeps -g CMakeToolchain \
  --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-connector
cmake -S <client 프로젝트> -B build-conan-connector \
  -DCMAKE_TOOLCHAIN_FILE=build-conan-connector/conan_toolchain.cmake -DCMAKE_BUILD_TYPE=Release
cmake --build build-conan-connector --parallel
```

**서버·Framework 전체 (`zlink-framework`).** `conan install .`은 `zlink-framework/<version>`이
적힌 `zlink-cpp-examples/quickstart`에서 Framework를 설치하는 명령이다. 출력·빌드 폴더를
vcpkg 및 client와 구분한다(`build-conan-framework`).

```bash
cd <zlink-cpp-examples>/quickstart
conan create ../packages/conan/zlink-framework --build=missing -s:a compiler.cppstd=17
conan install . --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-framework
cmake -S . -B build-conan-framework \
  -DCMAKE_TOOLCHAIN_FILE=build-conan-framework/conan_toolchain.cmake -DCMAKE_BUILD_TYPE=Release
cmake --build build-conan-framework --parallel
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

## 툴체인 및 런타임 제약

vcpkg·Conan 패키지와 GitHub Release prebuilt 아카이브는 같은 prebuilt 라이브러리를 설치한다.
소비자 도구는 다음 조건을 충족해야 한다.

| 플랫폼 | 조건 |
| --- | --- |
| Linux | glibc 2.38 이상과 libstdc++(Ubuntu 24.04·Debian 13부터 충족, Clang도 `-stdlib=libc++` 없이 libstdc++ 사용). **GCC 13 이상 필수**: Conan 레시피는 `validate()`에서 GCC 13 미만을 거부한다(`ConanInvalidConfiguration`). 설치된 헤더(`package_requirements.hpp`)는 `_GLIBCXX_RELEASE < 13`에서 경고를 출력하며, Linux·macOS 임계값은 배포 바이너리에서 산출한다 |
| macOS | macOS 15.0 이상 대상(`CMAKE_OSX_DEPLOYMENT_TARGET`). 13.3 이상 15.0 미만이면 경고만 출력하며 실행은 macOS 15.0 이상에서만 가능하다. 13.3 미만은 헤더가 요구하는 `std::to_chars(double)` 제약으로 실패한다(소스 빌드 포함). Apple Clang / Xcode 16.4의 `libc++`는 C++20 `stop_token`에 `-fexperimental-library`가 필요하며 `zlink::framework`가 이를 `INTERFACE` 옵션으로 전달한다 |
| Windows | **MSVC `/MD`(dynamic CRT) Release 필수**. vcpkg 포트(`portfile.cmake`)는 동적 라이브러리·동적 CRT(`ONLY_DYNAMIC_LIBRARY ONLY_DYNAMIC_CRT`)를 요구하고 Release 파일만 설치한다(`VCPKG_BUILD_TYPE release`). 소비자 컴파일 시 설치된 헤더(`package_requirements.hpp`)가 Debug CRT(`/MDd`, `/MTd`)와 `_ITERATOR_DEBUG_LEVEL != 0`을 오류로 거부하고 `/MT`에는 경고를 출력한다. Conan 레시피(`conanfile.py`)는 `runtime == "dynamic"`과 `runtime_type == "Release"`를 직접 검사해 `/MT`와 Debug CRT를 모두 거부한다. 묶음은 `C:\zlink`처럼 경로가 짧은 폴더에 푼다(MSVC 259자 경로 한계 `C1083`) |

---

## CMake FetchContent

vcpkg/Conan 없이 소스에서 직접 빌드한다.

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

### CMake build options

| option | 기본값 | 의미 |
|--------|--------|------|
| `ZLINK_STREAM_CONNECTOR_BUILD_E2E_CLIENT` | `ON` | e2e client 빌드 포함 |
| `ZLINK_STREAM_CONNECTOR_WITH_TLS` | `ON` | TLS/WSS transport |
| `ZLINK_STREAM_CONNECTOR_WITH_WEBSOCKET` | `ON` | WebSocket/WSS transport |
| `ZLINK_STREAM_CONNECTOR_WITH_LZ4` | `ON` | LZ4 압축 |
| `ZLINK_STREAM_CONNECTOR_BUILD_UNREAL` | `ON` | Unreal adapter 빌드 |
| `ZLINK_STREAM_CONNECTOR_BUILD_GODOT` | `OFF` | Godot adapter 빌드 |
| `ZLINK_STREAM_CONNECTOR_BUILD_AXMOL` | `OFF` | Axmol adapter 빌드 |

---

## CMake target 구성

| target | public include | 용도 |
|--------|---------------|------|
| `zlink::stream_connector` | `zlink/stream_connector.hpp` | core connector |
| `zlink::stream_connector_codecs` | `zlink/framework/codecs/json_stream_*.hpp` | codec 확장 |
| `zlink::stream_connector_throwing` | `zlink/stream_connector_throwing.hpp` | 예외 변환 adapter |
| `zlink::stream_e2e_client` | `zlink/stream_e2e_client.hpp` | e2e/perf scenario (`zlink-stream-connector` 패키지 내 interface target) |

위 target은 모두 `zlink_stream_connector_cpp` CMake config에서 제공된다. `zlink::stream_e2e_client`는 `zlink::stream_connector`와 `zlink::stream_connector_codecs`에 의존한다.

---

## 엔진 어댑터 배포

Unreal, Godot, Axmol 어댑터는 vcpkg/Conan이 아닌 source package로 배포한다.

| 어댑터 | 배포 방식 | 설명 |
|--------|---------|------|
| Unreal | source plugin (`.uplugin`) + generated native package | `Plugins/ZLinkStreamConnector/`에 배치하고 `ThirdParty/ZLink/`를 생성 |
| Godot | source GDExtension | `addons/zlink_stream_connector/`에 배치 |
| Axmol | CMake source | `third_party/` 또는 FetchContent |

각 어댑터는 core connector를 내부 ThirdParty로 포함하거나 설치된 CMake package를 참조한다. 어댑터 package 사용자가 서버 framework package를 설치할 필요는 없다.

Unreal plugin은 CMake target graph를 Unreal Build Tool에 직접 전달할 수 없으므로,
`Tools/package-third-party.cmake`가 configured CMake build에서 native package를 생성한다.
다음 명령은 Unreal adapter, C++ binding, Core runtime과 Core CMake package, 선택된
OpenSSL/LZ4 library와 상대 경로 manifest를 `ThirdParty/ZLink/`에 설치한다.

```bash
cmake \
  -DZLINK_UNREAL_BUILD_DIR=/absolute/path/to/framework/languages/cpp/build \
  -DZLINK_UNREAL_OUTPUT_DIR=/absolute/path/to/ThirdParty/ZLink \
  -DZLINK_UNREAL_CONFIGURATION=Release \
  -P framework/languages/cpp/connector/engines/unreal/Tools/package-third-party.cmake
```

`ZLinkStreamConnector.Build.cs`는 manifest를 읽어 include path, link library,
runtime file과 system library를 검증한 뒤 Unreal module에 등록한다. 패키지 경로를
plugin 밖에 둘 때는 `ZLINK_UNREAL_THIRDPARTY_ROOT`를 manifest 디렉터리로 지정한다.
Windows의 `ws2_32`, `mswsock`와 TLS에 필요한 system library도 manifest에 기록된다.
이는 Asio runtime source에 platform branch를 추가하는 방식이 아니라 build/package
단계에서 link dependency를 전달하는 방식이다. script는 `StreamConnector` CMake
component만 설치하므로 server framework와 HTTP client 산출물을 섞지 않는다. manifest에는
platform, architecture, configuration, compiler와 C++ standard를 기록하며, Unreal
module이 target과 다른 package를 사용하면 build를 중단한다. 설치된 CMake export는
LZ4 dependency를 package prefix 기준으로 참조하고 Windows Core import library도 함께
포함하므로 producer의 build 디렉터리에 의존하지 않는다.

Unreal Build Tool을 실행하기 전에 Unreal target이 실제로 선택한 compiler 값으로
`ZLINK_UNREAL_COMPILER_ID`와 `ZLINK_UNREAL_COMPILER_VERSION`을 설정해야 한다. 두 값은
manifest와 일치해야 하며, package를 다른 compiler 또는 CRT로 연결하려는 경우 build를
중단한다. system library 목록은 package 대상 platform과 Core export에서 결정하므로
package를 생성하는 host platform과 다른 target도 같은 manifest 규칙을 사용한다.
module은 `ReadOnlyTargetRules`의 `Platform`, `Architecture`, `Configuration` 속성을
사용하므로, 사용하는 Unreal version의 실제 UBT에서 이 API와 link를 함께 검증해야 한다.

---

## 의존성 요약

vcpkg·Conan 레시피가 소비자에게 요구하는 서드파티 의존성은 다음과 같다.

| 의존성 | vcpkg 포트 | Conan 패키지 | 요구하는 ZLink 패키지 |
|--------|-----------|--------------|----------------------|
| `nlohmann_json` | `nlohmann-json` | `nlohmann_json` | `zlink-stream-connector`, `zlink-framework` |
| `OpenSSL` | `openssl` | `openssl` | `zlink-framework` |
| `opentelemetry-cpp` | `opentelemetry-cpp` | `opentelemetry-cpp` | `zlink-framework` |
| `protobuf` | `protobuf` | `protobuf` | `zlink-framework` |

vcpkg에서는 `zlink-framework` 포트가 `zlink-stream-connector` 포트를 의존성으로 선언한다.
Conan에서는 각 패키지가 필요한 파일을 직접 포함한다.
