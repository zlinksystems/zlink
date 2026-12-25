[English](./README.md) | [한국어](./README.ko.md)

# Local package

이 디렉터리는 외부 registry에 publish하지 않고 Core release와 first-party
binding을 package하는 경로다. Core version은 root `VERSION`, binding package
version은 `bindings/<language>/VERSION`, Framework package version은
`framework/languages/<language>/VERSION`이 각각 소유한다. 기본 동작은 GitHub의
`core/v<VERSION>` release asset을 다운로드하고 checksum과 provenance를 확인한
뒤 binding이 사용할 Core prefix를 만드는 것이다. 기본 출력은
`.artifacts/wsl/` 아래에 생성된다.

## 버전 동기화

root `VERSION`은 Core release·public header·native payload version의 유일한
원본이다. 각 binding과 Framework의 `VERSION`은 해당 언어 package release
version의 유일한 원본이다. package manager manifest와 Framework binding
dependency pin은 같은 언어의 binding `VERSION`을, Core prefix·provenance·versioned
runtime은 root `VERSION`을, Framework manifest와 sample dependency pin은 같은
언어의 Framework `VERSION`을 따른다. C binding은 Core와 함께 배포하므로 별도
package version 없이 root `VERSION`을 사용한다. 다음 공식 진입점으로 동기화하고
검증한다.

Core, binding package 또는 Framework package release version을 변경할 때는 해당
소유 `VERSION` 파일만 수정한 뒤 `--sync-versions`를 실행한다. 언어별 manifest,
Framework dependency, sample pin과 sample runner의 local Core package 경로를 직접
찾아서 수정하지 않는다. 동기화 뒤에는 `--verify-versions`로 누락된 pin이 없는지
확인하고 local package를 생성한다.

```bash
scripts/local-package/build-wsl.sh --sync-versions
scripts/local-package/build-wsl.sh --verify-versions
```

일반 local-package build와 cache hit는 버전을 검사하고, 불일치하면 종료한다.
버전 파일을 변경한 뒤에는 위의 `--sync-versions`를 명시적으로 실행한다.
Framework package 자체 version과 언어별 sample pin도 같은 동기화 대상이다.

`--write`는 Node quickstart, StreamClient, board-tables의 consumer lock을
`npm install --package-lock-only --ignore-scripts --no-audit --no-fund`로 다시 만든다.
npm과 고정한 registry version에 대한 접근이 필요하다. 게시 전 package를 빌드할 때는
`python3 scripts/local-package/sync-version.py --write --local-packages`를 실행한다.
이 모드는 consumer의 root pin만 바꾸고 registry dependency tree는 다시 만들지 않는다.
이 임시 consumer lock으로 `npm ci`를 실행하지 않는다. local template 설치 경로는 lock을
삭제하고 실제 local tarball로 설치한다. consumer 변경을 게시하기 전에는 일반 `--write`를
다시 실행한다.

Node workspace lock은 참조하는 local tarball이 모두 존재할 때 다시 만든다. 아직 없으면
동기화가 보류 사실을 출력한다. tarball 생성 뒤, `npm ci` 전에 `--write --local-packages`를
다시 실행한다. binding 자체의 lock은 root version만 바꾼다.

`--check`는 offline으로 동작한다. root·workspace의 선언, 같은 version으로 설치된 package의
manifest, 존재하는 local tarball을 비교한다. root·workspace·관리 대상 package가 선언한 필수
dependency의 entry도 확인한다. 해당 version의
manifest나 tarball이 없는 registry package는 원래 dependency 선언 전체를 독립적으로 확인할 수
없으므로, 그 선언 자체의 누락은 offline 검사 범위에 포함하지 않는다. npm version range의
모든 호환 조건을 검사하지도 않는다.

### 장르 템플릿의 고정 버전

장르 템플릿은 공개 package만 쓰므로([템플릿 제작 규칙](../../framework/templates/TEMPLATE-AUTHORING.ko.md))
템플릿이 고정한 Framework·binding version은 Framework `VERSION`과 따로 움직인다.
언어마다 `framework/languages/<language>/templates/TEMPLATE_VERSIONS`가 소유한다
(`ZLINK_TEMPLATE_FRAMEWORK_VERSION`, binding을 고정하는 .NET·Java·Node는
`ZLINK_TEMPLATE_BINDING_VERSION`. Java 파일이 Java·Kotlin 템플릿을 함께 소유한다).
Java 파일은 Location 서버 이미지의 version(`ZLINK_TEMPLATE_LOCATION_SERVER_VERSION`)도 소유하며, 이 값은 각 템플릿의
`docker-compose.yml`에만 쓰인다.
.NET 파일은 fps-entry-lobby의 opt-in Network Sync package 고정값도 소유한다
(`ZLINK_TEMPLATE_NETWORK_SYNC_VERSION`, `ZLINK_TEMPLATE_NETWORK_SYNC_BINDING_VERSION`).
`--sync-versions`가 이 값을 템플릿의 package 설정과 README·AGENTS의 version 문장에 쓰고,
`--verify-versions`가 어긋난 템플릿을 찾는다. 이 검사는 git tag를 읽지 않는다.

공개 package를 게시한 뒤 이 파일의 값만 고치고 `--sync-versions`를 실행한다.
binding 고정값이 그 Framework 공개판이 요구한 binding과 같은지는
`scripts/templates/check-template-bindings.py`가 `framework-<language>/v<version>` tag로
확인한다. tag가 없으면 실패하므로 `git fetch --tags`가 필요하다.

Location 서버 image의 version은 이 파일에서 고치지 않는다. `framework/location-server/VERSION`이 소유하고,
`--sync-versions`가 그 값을 `ZLINK_TEMPLATE_LOCATION_SERVER_VERSION`과 샘플의 `location-server-image.txt`에 쓴다.

## 전체 빌드

```bash
scripts/local-package/build-wsl.sh
```

위 명령은 Core source를 별도로 build하지 않고 root `VERSION`의 release Core를
준비한 뒤, C는 Core version으로, 나머지는 각 `bindings/<language>/VERSION`으로
C, C++, .NET, Go, Java, Node.js, Python, Rust binding을 차례로 package한다.

`bindings/`와 `scripts/local-package/`가 깨끗하면 입력 hash에 해당하는 공유
binding package를 재사용한다. Cache key는 8개 binding의 입력 전체를 계속 포함하지만,
그 아래 package entry는 언어별로 불변 게시한다. Cache miss에서는 요청한 binding만
각각 빌드하므로 한 언어의 실패가 요청하지 않은 언어의 package 생성을 막지 않는다.
`.artifacts/wsl/`은 worktree별 디렉터리이며 binding package 파일만 공유 cache로
연결한다. Framework package와 빌드 디렉터리는 worktree별로 유지한다.

위 입력 경로에 staged·unstaged·untracked 변경이 있거나 기본 Release와 다른
빌드 설정·compiler flag를 사용하면 `.artifacts/wsl-private/`에서 빌드한다.
이때 특정 binding만 package하려면 언어 이름을 넘긴다.

```bash
scripts/local-package/build-wsl.sh dotnet java node
```

Cache key·도구 버전 조회와 cache 정리는 다음 명령을 사용한다.
공유 정책은 내부 문서(비공개 저장소 zlinksystems/docs의 `zlink/handbook/zlink-development-workflow.ko.md` §4.1)에서 정한다.

```bash
scripts/local-package/build-wsl.sh --cache-key
scripts/local-package/cache-prune.sh --keep 5 --dry-run
scripts/local-package/cache-prune.sh --keep 5
```

**Core release가 선행 조건이다 — 우회 경로는 없다(2026-08-28 확정).** Core source
변경을 검증할 때도 로컬 빌드로 대신하지 않고, 먼저 release를 만든 뒤 이 경로로
패키징한다. 절차는 다음으로 고정한다.

```bash
# ① root VERSION 확정 후 동기화·검증
scripts/local-package/build-wsl.sh --sync-versions
scripts/local-package/build-wsl.sh --verify-versions

# ② release 커밋에 태그를 만들어 푸시한다
git tag core/v<VERSION> <release-commit> && git push origin core/v<VERSION>

# ③ 태그 ref로 빌드 워크플로를 dispatch한다 — build.yml은 태그 push로는 돌지 않는다
GH_REPO=zlinksystems/zlink gh workflow run build.yml --ref core/v<VERSION> -f libzlink_version=<VERSION>

# ④ release asset 생성을 확인한다
GH_REPO=zlinksystems/zlink gh release view core/v<VERSION>

# ⑤ local package를 생성한다 (release 다운로드 + checksum·provenance 검증)
scripts/local-package/build-wsl.sh cpp dotnet java node
```

release가 아직 없으면 ⑤가 404로 실패하는 것이 정상이다 — 그때는 ②~④를 먼저
끝낸다. 이전에 있던 `--core-source local`·`--core-prefix` 우회와
`core/build-wsl.sh` 로컬 core 빌더는 제거했다.

Core local package는 다음 구조를 사용한다.

```text
.artifacts/wsl/install/zlink-core/<VERSION>/
  include/
  lib/libzlink.so
  lib/libzlink.so.0
  lib/libzlink.so.<VERSION>
  share/zlink/core-package-provenance.json
```

release Core prefix는 기본적으로 `~/.cache/zlink/core/<VERSION>/linux-x64/`에
cache된다. 이미 같은 version과 platform의 provenance가 있으면 다운로드와
Core build를 반복하지 않는다. 다른 위치를 사용하려면 다음처럼 지정한다.

```bash
bash scripts/local-package/core/fetch-release.sh \
  --version <VERSION> \
  --platform linux-x64 \
  --cache-dir /absolute/path/zlink-core-cache
```

`<VERSION>`은 release/package version이다. native runtime의 SONAME도 같은
release line에 맞춰 `libzlink.so.0`으로 생성한다. 외부 dependency의 버전은
이 정책의 대상이 아니다.

## binding별 출력

- C: `.artifacts/wsl/c/zlink-c-<CORE_VERSION>.tar.gz`
- C++: `.artifacts/wsl/install/zlink-cpp/<CPP_BINDING_VERSION>/`
- .NET: `.artifacts/wsl/nuget/Zlink.<DOTNET_BINDING_VERSION>.nupkg`
- Go: `.artifacts/wsl/go/zlink-go-<GO_BINDING_VERSION>.tar.gz`
- Java: `.artifacts/wsl/maven/systems/zlink/zlink/<JAVA_BINDING_VERSION>/`
- Node.js: `.artifacts/wsl/npm/zlink-systems-zlink-<NODE_BINDING_VERSION>.tgz`
- Python: `.artifacts/wsl/python/zlink-<PYTHON_BINDING_VERSION>-*.whl` 및 source archive
- Rust: `.artifacts/wsl/rust/zlink-<RUST_BINDING_VERSION>.crate`

Go의 public module path는 `zlink.systems/zlink`이며, release version과
import path를 분리한다. 모든 binding package는 Core provenance에 기록된
`VERSION` runtime과 public header를 사용한다.

## Windows native 검증

Windows 작업에서도 binding은 Core source를 먼저 build하지 않고 release prefix를
사용한다. 다음 명령은 Windows x64 Core release를 다운로드하고 검증한다.

```powershell
# fetch-release.ps1은 진행 상황을 host stream으로, prefix 경로만 stdout으로 낸다.
# 같은 세션에서 `&`로 호출해야 $prefix에 경로만 들어온다. 자식 powershell.exe로
# 부르면 진행 메시지까지 stdout에 섞여 들어온다.
$prefix = & .\scripts\local-package\coreetch-release.ps1

# C++/.NET/Java/Node binding 전체 또는 언어별 package
scripts/local-package/build-windows.ps1 -SyncVersions
scripts/local-package/build-windows.ps1 -VerifyVersions
scripts/local-package/build-windows.ps1 -CorePrefix $prefix
scripts/local-package/cpp/build-windows.ps1 -CorePrefix $prefix
scripts/local-package/dotnet/build-windows.ps1 -CorePrefix $prefix
scripts/local-package/java/build-windows.ps1 -CorePrefix $prefix
scripts/local-package/node/build-windows.ps1 -CorePrefix $prefix

# Framework가 소비하는 .NET/Java/Node HTTP client local package
scripts/local-package/http-client/build-windows.ps1
```

기본 prefix는 `%LOCALAPPDATA%\zlink\core\<VERSION>\windows-x64\`이다. 진행 중인
Windows Core 변경이 필요한 경우에는 기존 `core/build/windows-x64/install/`을
local source fallback 입력으로 사용한다. WSL 출력과 Windows 출력을 서로 바꾸어
사용하지 않는다.

Windows의 local source fallback build 조건은 `.github/workflows/build.yml`의 Windows x64 job과 맞춘다.
즉 Visual Studio 17 2022 x64 generator에서 `Release`, `BUILD_SHARED=ON`,
`BUILD_STATIC=ON`, `BUILD_TESTS=OFF`, C++17을 사용하고, `ENABLE_LTO`는 기본값을
유지한다. 이 조건의 표준 runtime은 MSVC dynamic CRT(`/MD`)이며, 결과는
`core/build/windows-x64/install/`에 설치한다.

Java 22 FFM에서 JDK가 먼저 로드한 `msvcp140.dll`과 `/MD` Core의 C++ runtime이
충돌하는 환경에서는 Java 검증용 `/MT` Core를 별도 build directory로 만든다. 이
variant를 공통 CI runtime이나 다른 binding의 staged runtime과 섞지 않으며, Java
계획 문서에서 별도 증적으로 기록한다.

Windows package 입력과 결과는 다음 경로를 사용한다.

- 입력은 모두 release prefix 하나다. `-CorePrefix <prefix>`로 준다.
- 결과는 언어별 package manager 형식으로 `.artifacts/windows/` 아래에 나온다.

| 언어 | 결과 |
| --- | --- |
| .NET | `.artifacts/windows/nuget/Zlink.<binding-version>.nupkg` (+ `.snupkg`) |
| C++ | `.artifacts/windows/install/zlink-cpp/<binding-version>/` |
| Java | `.artifacts/windows/maven/systems/zlink/zlink/<binding-version>/zlink-<binding-version>.jar` |
| Node.js | `.artifacts/windows/npm/zlink-systems-zlink-<binding-version>.tgz` |

`.artifacts/windows/`의 `build/`, `staging/`, `logs/`는 중간 산출물이며 package 내용이 아니다.
`build-windows.ps1 -Language`는 `cpp`, `dotnet`, `java`, `node` 넷만 받는다. Go·Python·Rust
package는 Windows local-package 경로가 만들지 않는다.

Windows native package 생성 절차를 통합할 때는 이 경로와 언어별 version pinning을 함께
갱신한다.

## Core runtime 동기화

`native/sync-local-core-libs.sh`는 `ZLINK_CORE_PACKAGE_PREFIX`가 가리키는
검증된 Core prefix의 `<VERSION>` runtime과 public header를 binding 작업
디렉터리에 복사한다. 이 환경 변수가 없을 때만 `core/build/lib`와
`core/include`를 local source fallback으로 사용한다.

```bash
scripts/local-package/native/sync-local-core-libs.sh
```

이 파일들은 local package build 입력이다. release package를 만들 때는
script가 생성한 native 파일을 별도로 commit하지 않는다.
