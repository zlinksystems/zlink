# C++ Quickstart — 설치부터 첫 요청까지

!!! info "이 장을 읽고 나면"

    패키지를 설치하고, 두 process가 서로 호출하는 최소 project를 실행할 수 있다.

저장소의 [`framework/languages/cpp/quickstart/`](../../../languages/cpp/quickstart/)
프로젝트다. 아래 코드 블록은 사이트를 빌드할 때 그 파일에서 읽는다. location store 없이
process 둘이 서로의 endpoint를 직접 지정해 request/reply 한 번을 주고받는다.

방과 플레이어를 추가할 때는 [서버 안내서](guide/server/README.ko.md)에서 프로세스 구성에 맞는 저장소를 확인하세요.

## 0. 예제 저장소 clone

이 장의 project는 `zlink-cpp-examples` 저장소의 `quickstart/`이며, 기능 가이드가 읽는
program인 `tutorial/`과 `samples/`도 같은 저장소에 있다.

```bash
git clone https://github.com/zlinksystems/zlink-cpp-examples.git
cd zlink-cpp-examples/quickstart
```

`main`은 최신 릴리스에 그 뒤의 수정을 더한 것이고, 패키지 버전은 그 릴리스에 맞춰져 있다.
이전 릴리스는 tag `vA.B.C`로 받는다(`git checkout vA.B.C`). 이슈와 PR은 `zlinksystems/zlink`로
보낸다.

## 1. 설치

- CMake 3.24 이상, C++20 컴파일러. framework가 C++20 coroutine을 사용하며, `quickstart/CMakeLists.txt`와
  `bootstrap.cmake`가 CMake 3.24 이상을 요구한다([IDE](#7-ide에서-열기) preset 포함)
- 툴체인·런타임 제약은 아래 [prebuilt 제약 조건](#14-툴체인-및-런타임-제약)을 따른다

`zlink`는 아직 공식 vcpkg registry와 ConanCenter에 없다. 설치 레시피는 `zlink-cpp-examples`
저장소(`packages/vcpkg`, `packages/conan/zlink-stream-connector`,
`packages/conan/zlink-framework`, `quickstart/conanfile.txt`)와 GitHub Release 자산인
`zlink-framework-cpp-<version>-recipes.tar.gz`로 제공된다. 패키지는 client 전용
`zlink-stream-connector`와 서버·Framework 전체(Core·C++ binding 포함)를 담는
`zlink-framework`로 나뉜다. 출시 시 `.github/workflows/cpp-packages-check.yml`이 지원
플랫폼(`linux-x64`, `linux-arm64`, `macos-arm64`, `windows-x64`)에서 vcpkg와 Conan
설치·빌드·실행을 자동 검증한다.

| 경로 | 구성 |
|---|---|
| vcpkg overlay port | `../packages/vcpkg`에서 `zlink-framework` 또는 `zlink-stream-connector` 설치 |
| Conan recipe | `../packages/conan/<패키지>`로 `conan create` 후 `conan install` 실행 |
| GitHub Release | `zlink-framework-cpp-<version>-<플랫폼>.tar.gz` prebuilt 묶음을 받아 푼다(`bootstrap.cmake`가 자동화) |

아카이브 경로의 명령은 프로젝트의
[`README.md`](../../../languages/cpp/quickstart/README.md)에 있다.

### 1.1 vcpkg

`zlink-cpp-examples/quickstart`에서 다음 명령을 실행한다. `zlink-framework` 포트는
`zlink-stream-connector`와 서드파티 의존성(`nlohmann-json`, `openssl`, `opentelemetry-cpp`,
`protobuf`)을 함께 설치한다.

```bash
# 서버·Framework 전체 (Core, C++ binding 포함)
vcpkg install zlink-framework --overlay-ports=../packages/vcpkg

# client 전용 (Stream Connector만 필요한 경우)
vcpkg install zlink-stream-connector --overlay-ports=../packages/vcpkg
```

`zlink-framework`를 설치한 경우 `quickstart` 프로젝트를 vcpkg toolchain으로 구성하고 빌드한다.
`zlink-stream-connector`만 설치했다면 `quickstart`는 `zlink_framework`를 요구하므로
`find_package(zlink_stream_connector_cpp CONFIG REQUIRED)`를 쓰는 별도 client 프로젝트로 구성한다.
Windows에서는 `cmake --build`에 `--config Release`를 붙인다.

```bash
cmake -S . -B build-vcpkg \
  -DCMAKE_TOOLCHAIN_FILE=$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake
cmake --build build-vcpkg --parallel
```

### 1.2 Conan

`zlink-cpp-examples/quickstart`에서 다음 명령을 실행한다. `-s:a compiler.cppstd=17`은
서드파티 의존성을 C++17로 빌드하는 설정이며, 소비자 CMake가 `cxx_std_20`을 지정한다.
`zlink-framework` 레시피는 서드파티 의존성(`nlohmann_json`, `openssl`, `opentelemetry-cpp`,
`protobuf`)을 선언하고, `zlink-stream-connector` 레시피는 `nlohmann_json`만 선언한다.

```bash
conan profile detect

# 서버·Framework 전체 (Core, C++ binding 포함)
conan create ../packages/conan/zlink-framework --build=missing -s:a compiler.cppstd=17
conan install . --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-framework
cmake -S . -B build-conan-framework \
  -DCMAKE_TOOLCHAIN_FILE=build-conan-framework/conan_toolchain.cmake -DCMAKE_BUILD_TYPE=Release
cmake --build build-conan-framework --parallel
```

`conan install .`은 `zlink-framework/<version>`이 적힌 `quickstart/conanfile.txt`를 기준으로
실행한다. 구성은 다음과 같다.

```ini
[requires]
zlink-framework/<version>

[generators]
CMakeDeps
CMakeToolchain
```

외부 client만 필요하면 `zlink-stream-connector` 레시피와 별도 출력·빌드 폴더를 사용한다.

```bash
conan create ../packages/conan/zlink-stream-connector --build=missing -s:a compiler.cppstd=17
conan install --requires="zlink-stream-connector/<version>" -g CMakeDeps -g CMakeToolchain \
  --build=missing -s:a compiler.cppstd=17 --output-folder=build-conan-connector
```

Windows에서는 `cmake --build`에 `--config Release`를 붙인다.

### 1.3 GitHub Release

GitHub Release는 플랫폼별 prebuilt 아카이브
`zlink-framework-cpp-<version>-<플랫폼>.tar.gz`와 패키지 매니저 레시피 묶음
`zlink-framework-cpp-<version>-recipes.tar.gz`를 함께 제공한다. `bootstrap.cmake`는
현재 플랫폼의 prebuilt 아카이브를 받아 `.zlink/install/`에 풀며 별도 패키지 매니저 없이
Core·C++ binding·framework 라이브러리와 서드파티를 단일 prefix에 배치한다.

아카이브 경로의 절차와 명령은 프로젝트의
[`README.md`](../../../languages/cpp/quickstart/README.md)에 있다.

### 1.4 툴체인 및 런타임 제약

vcpkg·Conan 패키지와 GitHub Release prebuilt 아카이브는 같은 prebuilt 라이브러리를 설치한다.
소비자 도구는 다음 조건을 충족해야 한다.

| 플랫폼 | 조건 |
| --- | --- |
| Linux | glibc 2.38 이상과 libstdc++(Ubuntu 24.04·Debian 13부터 충족, Clang도 `-stdlib=libc++` 없이 libstdc++ 사용). **GCC 13 이상 필수**: Conan 레시피는 `validate()`에서 GCC 13 미만을 거부한다(`ConanInvalidConfiguration`). 설치된 헤더(`package_requirements.hpp`)는 `_GLIBCXX_RELEASE < 13`에서 경고를 출력하며, Linux·macOS 임계값은 배포 바이너리에서 산출한다 |
| macOS | macOS 15.0 이상 대상(`CMAKE_OSX_DEPLOYMENT_TARGET`). 13.3 이상 15.0 미만이면 경고만 출력하며 실행은 macOS 15.0 이상에서만 가능하다. 13.3 미만은 헤더가 요구하는 `std::to_chars(double)` 제약으로 실패한다(소스 빌드 포함). Apple Clang / Xcode 16.4의 `libc++`는 C++20 `stop_token`에 `-fexperimental-library`가 필요하며 `zlink::framework`가 이를 `INTERFACE` 옵션으로 전달한다 |
| Windows | **MSVC `/MD`(dynamic CRT) Release 필수**. vcpkg 포트(`portfile.cmake`)는 동적 라이브러리·동적 CRT(`ONLY_DYNAMIC_LIBRARY ONLY_DYNAMIC_CRT`)를 요구하고 Release 파일만 설치한다(`VCPKG_BUILD_TYPE release`). 소비자 컴파일 시 설치된 헤더(`package_requirements.hpp`)가 Debug CRT(`/MDd`, `/MTd`)와 `_ITERATOR_DEBUG_LEVEL != 0`을 오류로 거부하고 `/MT`에는 경고를 출력한다. Conan 레시피(`conanfile.py`)는 `runtime == "dynamic"`과 `runtime_type == "Release"`를 직접 검사해 `/MT`와 Debug CRT를 모두 거부한다. 묶음은 `C:\zlink`처럼 경로가 짧은 폴더에 푼다(MSVC 259자 경로 한계 `C1083`) |

### 1.5 필요할 때 추가하는 target

| target | 언제 추가하나 |
| --- | --- |
| `zlink::framework_locations_etcd` | etcd location store로 자동 연결을 사용할 때([Location](guide/server/25-location.ko.md)) |
| `zlink::framework_codec_messagepack` | MessagePack 확장을 사용할 때. Protobuf는 Framework에 내장되어 있다([Handler와 메시지 처리](guide/server/31-handler-dispatch.ko.md#3-codec--payload를-바이트로-바꾼다)) |
| `zlink::stream_connector` | 외부 client(게임 client·모바일)를 만들 때([STREAM](guide/server/23-stream.ko.md)) |
| `zlink::http_client` | 서버에서 HTTP를 호출할 때([HTTP Client 가이드](guide/http-client/README.ko.md)) |

서버 Framework runtime은 [Elastic License 2.0](../../../LICENSE)([한국어 번역](../../../LICENSE.ko.md))을 따릅니다. 이전 버전은 각 버전에 고지된 라이선스를 따릅니다.

client connector와 `samples/`, `tutorial/`, `quickstart/`,
`framework/languages/shared_sample/`의 복사 사용 예제 코드는 Apache-2.0을
따릅니다. connector 테스트, performance gate 소스와 connector e2e fixture는
Elastic License 2.0을 따릅니다.
`core`와 `bindings`는 MPL-2.0, `zlink::http_client`는 Apache-2.0을 따릅니다.

## 2. 소비자 쪽 CMake

설치가 끝나면 소비자 project의 CMake는 다음과 같다.

```cmake title="CMakeLists.txt"
--8<-- "framework/languages/cpp/quickstart/CMakeLists.txt"
```

## 3. 공유 계약

메시지 타입에 `NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE`가 필요하다. 기본 JSON serializer가
ADL로 `to_json`/`from_json`을 찾으므로 bare struct는 직렬화되지 않는다.

```cpp title="Shared/messages.hpp"
--8<-- "framework/languages/cpp/quickstart/Shared/messages.hpp"
```

## 4. 처리하는 쪽

`object_role` 기본값은 `none`이다. 이 구성은 channel만 쓰는 node임을 드러내기 위해
`none`을 명시한다. `routing_id`는 필수다. 이 예제는 `127.0.0.1`에 bind하므로 같은 host의 process만 접속하며, Windows에서
방화벽 허용 창이 뜨지 않는다. 다른 host나 container에서 접속해야 하면 접속 가능한 주소에 bind하고
`advertise_host`로 그 주소를 광고한다.

```cpp title="Server/main.cpp"
--8<-- "framework/languages/cpp/quickstart/Server/main.cpp"
```

## 5. 호출하는 쪽

HTTP handler는 경로 파라미터를 인자로 받지 않는다. `http_request_t`를 받아
`request.route_values`에서 꺼낸다.

```cpp title="Client/main.cpp"
--8<-- "framework/languages/cpp/quickstart/Client/main.cpp"
```

## 6. 실행

`bootstrap.cmake`가 §1의 설치를 대신하고 이 project를 `build/`에 구성한다. 이 플랫폼의
framework prebuilt를 받아 `.zlink/install/`에 풀 뿐 아무것도 빌드하지 않는다. `tutorial/`을 먼저
bootstrap했으면 `cmake -DZLINK_ROOT=../tutorial/.zlink -P bootstrap.cmake`로 그 prefix를 재사용한다.

```bash
cd zlink-cpp-examples/quickstart
cmake -P bootstrap.cmake
cmake --build build --parallel

# 터미널 두 개. server를 먼저 실행한다.
./build/quickstart_server
./build/quickstart_client

curl http://127.0.0.1:5083/hello/world
```

§1의 GitHub Release prebuilt 묶음을 직접 풀었다면 bootstrap 대신 `cmake -S . -B build -DCMAKE_PREFIX_PATH=<framework
install prefix>`로 구성한다. 응답은 `"hello, world"`, 상태 코드 200이다.

## 7. IDE에서 열기

CMake project이므로 IDE는 `CMakeLists.txt`와 preset을 그대로 읽는다. `bootstrap.cmake`는 이
폴더를 구성한 인자(framework install prefix, C++ 표준, generator)를 그대로
`CMakeUserPresets.json`의 preset **`zlink`**로 남기므로, **§6의 `cmake -P bootstrap.cmake`를 한 번
실행한 뒤 폴더를 열고 그 preset을 고르면** 끝이다. 환경 변수는 필요 없다. preset은 §6과 같은
`build/`에 구성하므로 터미널에서 빌드한 결과를 IDE가 이어서 쓴다. `CMakeUserPresets.json`은
bootstrap이 매번 다시 쓰고 git이 무시하므로 손으로 고치지 않는다 — 값을 바꿔야 하면 bootstrap을
다시 실행한다. Windows preset은 Release 하나다 — prebuilt가 Release로 빌드되어 있어 Debug
consumer를 링크할 수 없다.

### 7.1 Visual Studio 2022 · 2026

**C++를 사용한 데스크톱 개발** 워크로드와 그 안의 **Windows용 C++ CMake 도구** 구성 요소가
필요하다.

1. 터미널에서 `cmake -P bootstrap.cmake`를 실행한다(§6).
2. **파일 → 열기 → 폴더**로 `quickstart/`를 연다. 솔루션 파일은 필요 없다.
3. 구성 드롭다운에서 **`zlink bootstrap (Release)`** 를 고른다.
4. **빌드 → 모두 빌드.**
5. 시작 항목에서 `quickstart_server.exe`를 골라 실행하고, 이어서 `quickstart_client.exe`를
   실행한 뒤 터미널에서 확인한다.

    ```powershell
    curl http://127.0.0.1:5083/hello/world
    ```

### 7.2 Rider · CLion

JetBrains IDE(Rider의 C++ 지원, CLion)도 폴더를 열면 CMake project로 인식하고 preset을 profile로
읽는다.

1. 터미널에서 `cmake -P bootstrap.cmake`를 실행한다(§6). WSL에서 빌드하려면 WSL 안에서 실행한다.
2. **File → Open**으로 `quickstart/` 폴더를 연다.
3. **Settings → Build, Execution, Deployment → CMake**에 preset `zlink`가 profile로 나열된다.
   그것을 켠다. Toolchain은 Windows에서 Visual Studio, WSL에서 빌드하면 WSL toolchain을 고른다.
4. CMake 로드가 끝나면 run configuration에 `quickstart_server`·`quickstart_client`가 생긴다.
   `quickstart_server`를 실행한 뒤 `quickstart_client`를 실행하고 터미널에서 확인한다.

    ```bash
    curl http://127.0.0.1:5083/hello/world
    ```

종료는 IDE의 Stop 버튼으로 한다.

## 8. 첫 실행이 안 될 때 확인할 항목

| 증상 | 확인할 항목 |
| --- | --- |
| `find_package`가 실패한다 | `cmake -P bootstrap.cmake`가 `bootstrap complete`로 끝났는지, `.zlink/install/lib/cmake/zlink_framework/`가 있는지 확인한다. 직접 설치했다면 `CMAKE_PREFIX_PATH`가 framework install prefix를 가리키는지 확인한다 |
| server가 location store를 요구한다 | `set_object_role`을 `none`으로 지정했는지 확인한다 |
| startup이 실패한다 | 두 process의 mesh 이름이 같은지, `routing_id`를 지정했는지 확인한다 |
| 메시지가 직렬화되지 않는다 | 메시지 타입에 `NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE`를 붙였는지 확인한다 |
| 호출이 대상 없음으로 끝난다 | 받는 쪽이 그 channel 이름을 server 역할로 등록했는지, 두 process가 peer로 연결됐는지 확인한다 |

## 9. 옮겨 갈 것

| 파일 | 내용 |
|---|---|
| `CMakeLists.txt` | `find_package(zlink_framework CONFIG REQUIRED)`와 `zlink::framework` 링크 |
| `Shared/messages.hpp` | `packet_name`과 `NLOHMANN_DEFINE_TYPE_NON_INTRUSIVE` |
| `Server/main.cpp` | `add_route_mesh` → `listen` → `set_object_role(none)`·`set_routing_id`·`set_advertise_host` → handler 등록 |
| `Client/main.cpp` | client 역할 지정, `peer_connections().connect(...)`, `request_to_channel(...)` |

## 10. 다음으로 읽을 것

이 두 process는 endpoint를 서로 직접 적어 연결한다. 서버를 늘리거나 다른 주소로 다시 시작해도
호출 코드를 그대로 두려면 자동 연결이 필요하고, 그것은
[Location](guide/server/25-location.ko.md)이 다룬다.

- 개념을 먼저 확인할 때 — [핵심 개념](guide/server/03-concepts.ko.md)
- 이름으로 호출하는 경로 — [Channel 메시징](guide/server/20-channel-messaging.ko.md)
- id로 호출하는 상태 객체 — [Spot](guide/server/21-spot.ko.md) · [Actor](guide/server/22-actor.ko.md)
- 완결된 업무 흐름을 볼 때 — [샘플 고르기](guide/server/14-samples.ko.md)
