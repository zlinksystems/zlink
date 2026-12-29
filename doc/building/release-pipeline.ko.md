[English](./release-pipeline.md) | [한국어](./release-pipeline.ko.md)

# 빌드·배포 파이프라인 한눈에 보기

이 문서는 zlink의 각 구성 요소가 **어디서(GitHub Actions 워크플로우), 무엇으로(트리거·인증),
어디로(공개 채널)** 빌드되고 배포되는지를 한 장에 정리한다. 절차 세부는
[패키징 가이드](./packaging.ko.md), 계정·secret은 내부 문서(비공개 저장소 zlinksystems/docs의 `zlink/ops/release-accounts.ko.md`)를 본다.
모든 배포는 GitHub Actions에서 수행하며 로컬 PC에서 publish하지 않는다. 새 npm 패키지의 첫 판만 예외다([4절](#4-채널별-동작-방식)).

## 1. 구성 요소별 배포 경로

| 구성 요소 | 산출물 | 공개 채널 | 워크플로우 | 트리거 | 인증 |
| --- | --- | --- | --- | --- | --- |
| Core (`core/`) | 4개 지원 플랫폼의 native archive(플랫폼마다 `.tar.gz`·`.zip`), source tarball, checksums, provenance | GitHub Release `core/vX.Y.Z` | `build.yml` | `core/vX.Y.Z` 태그를 만든 뒤 그 ref로 `workflow_dispatch` | `GITHUB_TOKEN` |
| Core (Conan) | recipe | ConanCenter | 없음(PR) | `conan-io/conan-center-index`에 `recipes/zlink/` PR | GitHub 계정 |
| Core (vcpkg) | port | microsoft/vcpkg | 없음(PR) | `microsoft/vcpkg`에 `ports/zlink/` + `versions/` PR | GitHub 계정 |
| Binding C++ | source archive(`bindings/cpp` 전체 + root LICENSE; vcpkg port·Conan recipe가 설치된 Core package에 맞춰 빌드) | GitHub Release `cpp/vX.Y.Z` | `bindings-release.yml` | `cpp/v*` 태그 또는 `create_release=true` dispatch | `GITHUB_TOKEN` |
| Binding Node | `@zlink-systems/zlink` (4개 지원 플랫폼의 prebuild 포함) | npm | `bindings-release.yml` | `node/v*` 태그 또는 `publish_registry=true` dispatch | npm Trusted Publishing(OIDC, provenance) |
| Binding Java | `systems.zlink:zlink`(4개 지원 플랫폼의 Core 포함), `zlink-ext-netty` | Maven Central, GitHub Packages | `bindings-release.yml` | `java/v*` 태그 또는 `publish_registry=true` dispatch | `MAVEN_CENTRAL_*`, `SIGNING_*`(GPG) |
| Binding .NET | `Zlink` nupkg (+snupkg) | nuget.org | `release-dotnet.yml` (target `binding`) | `dotnet/v*` 태그 또는 `publish_registry=true` dispatch | nuget Trusted Publishing(`NuGet/login`, 정책 `zlink-dotnet-release`) |
| Framework C++ | source archive + sha256(`framework/languages/cpp/scripts/package-source.py`: `packaging/`을 뺀 `framework/languages/cpp` + `framework/runtime` + `framework/LICENSE`, 커밋에서 바이트 단위로 재현, generated protocol header를 `--check`로 검증, 해시는 태그의 레시피 값과 같아야 한다), 4개 지원 플랫폼의 shared prebuilt archive + sha256(Framework shared library·header·CMake config와 해당 플랫폼의 Core prebuilt·C++ binding 포함), prebuilt archive 기반 레시피 묶음 `zlink-framework-cpp-<A.B.C>-recipes.tar.gz`(`cpp-packages-check.yml`이 생성). 모든 자산은 하나로 결정한 릴리스 ref(태그 실행은 `framework-cpp/v*`, 게시하는 dispatch는 `framework-cpp/vA.B.C` 태그를 fetch)에서 빌드하고, 모두 만들어진 뒤에 한 job이 GitHub Release에 첨부한다. 게시하지 않는 dispatch는 띄운 커밋을 쓰고 Release를 건드리지 않는다. 게시 전의 확인은 [§4](#4-채널별-동작-방식)에 있다. | 결정된 릴리스 ref의 GitHub Release | `framework-release.yml`, runner·compiler matrix는 `framework/languages/cpp/packaging/prebuilt-platforms.json` | `framework-cpp/v*` 태그 또는 `target=cpp`, `publish_registry=true` dispatch | `GITHUB_TOKEN` |
| Framework Node | `@zlink-systems/*` 패키지, 태그 push 시 Unity WebGL UPM tarball(`com.zlink.stream-connector.webgl-*.tgz`) | npm, GitHub Release `framework-node/vA.B.C` | `framework-release.yml` | `framework-node/v*` 태그 또는 `target=node`, `publish_registry=true` dispatch | npm Trusted Publishing(패키지별 등록), `GITHUB_TOKEN`(UPM 첨부) |
| Framework JVM | `systems.zlink:zlink-framework-*` artifact (Kotlin 포함) | Maven Central | `framework-release.yml` | `framework-java/v*` 태그 또는 `target=java`, `publish_registry=true` dispatch | `MAVEN_CENTRAL_*`, `SIGNING_*` |
| Framework .NET | `Zlink.Framework*`, `Zlink.HttpClient`, `Zlink.Stream.Connector`, `Zlink.NetworkSync.Server`, `Zlink.NetworkSync` 등, 태그 push 시 NetworkSync Unity UPM tarball(`com.zlink.network-sync-*.tgz`) | nuget.org, GitHub Release `framework-dotnet/vA.B.C` | `release-dotnet.yml` (target `framework`) | `framework-dotnet/v*` 태그 또는 `target=framework`, `publish_registry=true` dispatch | nuget Trusted Publishing, `GITHUB_TOKEN`(UPM 첨부) |
| Location 서버 | image `ghcr.io/zlinksystems/zlink-location:A.B.C`(linux/amd64, linux/arm64) | GitHub Container Registry | `location-server-release.yml` | `publish_registry=true` dispatch | `GITHUB_TOKEN` |
| 문서 사이트 | mkdocs 정적 사이트 | GitHub Pages | `docs.yml` | dispatch | `GITHUB_TOKEN` |
| Examples 미러 | `framework/languages/<lang>/{quickstart,tutorial,samples}`를 `scripts/tutorial/export_examples.py`로 내보낸 tree | 읽기 전용 저장소 열하나: 언어마다 `zlinksystems/zlink-<lang>-examples`(다섯)와 게임 엔진 쪽 여섯. Java와 Kotlin은 tree는 분리하지만 Java framework 릴리스를 함께 쓴다. `main` = 최신 릴리스 + 그 뒤의 수정, 태그 `vA.B.C` | `examples-mirror.yml` | 릴리스 워크플로(`framework-release.yml`·`release-dotnet.yml`)가 그 언어의 패키지 게시·tutorial 검증 뒤 `workflow_call`로 호출(미러에도 태그; 태그 push 자체는 이 워크플로를 돌리지 않는다 — 그 시점엔 패키지가 아직 없다, #884) 또는 `ref` dispatch. `main` push로는 돌지 않는다 — 릴리스 사이의 main 예제는 게시 전 API를 써서 smoke가 실패한다(#997). push 전에 `examples-smoke.yml`이 같은 tree를 checkout 없이 그 언어 lane만 빌드·실행한다 | 미러별 write deploy key(`EXAMPLES_MIRROR_KEY_<LANG>`) |

Python·Go·Rust binding은 `bindings-release.yml`에 job이 있으나 공개 배포 범위 밖이다.
`core-conan-release.yml`은 사내 Conan remote용 legacy 워크플로우로, secret이 없어 동작하지 않는다.

## 2. 빌드 스크립트와 도구 위치

| 대상 | 로컬 빌드 진입점 | CI·릴리스에서의 빌드 | 산출물 |
| --- | --- | --- | --- |
| Core | `scripts/build-core.sh dev\|release\|release-gate` (트리 `core/build-dev`, `core/build-release`). CMake 직접 빌드는 [빌드 가이드](./build-guide.ko.md)·[CMake 옵션](./cmake-options.ko.md) | `build.yml`의 플랫폼 job이 `core/`를 CMake로 빌드해 `core/dist/<platform>/`를 아카이브 | GitHub Release `core/vX.Y.Z` 자산 |
| Core 로컬 prefix | `scripts/local-package/core/fetch-release.sh --version V --platform P` (릴리스 아카이브 → `~/.cache/zlink/core/<V>/<P>`), `scripts/gate/materialize-local-core-prefix.sh` (dev 빌드 → prefix) | 모든 binding·framework job이 같은 `fetch-release.sh`를 사용 | `~/.cache/zlink/core/`, CI는 `.artifacts/core-release/` |
| Bindings 7언어 | `scripts/local-package/build-wsl.sh [cpp\|node\|java\|dotnet\|python\|go\|rust\|c]` (Windows `build-windows.ps1`); 언어별 테스트 `bindings/<lang>/tests/run_tests.sh` | `bindings-release.yml`·`release-dotnet.yml` 각 job의 "Build and test" 단계 | `.artifacts/wsl/{npm,nuget,maven,install}/` |
| Framework C++ | `framework/languages/cpp/CMakePresets.json` preset, Windows `build-windows.ps1`(Ninja와 Visual Studio 2022의 컴파일러·vcpkg. `VCPKG_ROOT`가 없으면 개발자 셸의 설치 또는 `vswhere`가 찾은 설치를 사용한다); 샘플 `samples/<name>/run_sample.sh` | `framework-release.yml`이 source archive와 linux-x64·linux-arm64·macos-arm64·windows-x64 shared prebuilt archive를 만든다 | GitHub Release `framework-cpp/vA.B.C` |
| Framework .NET | `dotnet build framework/languages/dotnet/Zlink.Framework.sln` (`ZLINK_LOCAL_PACKAGE_ROOT` 필요); 샘플 `samples/<name>/<name>.sln` | `framework-dotnet.yml`(검증), `release-dotnet.yml` target `framework`(pack·push) | nuget.org |
| Framework JVM | `framework/languages/java/gradlew assemble` (테스트는 `test`); Central bundle `scripts/upload-central-bundle.sh` | `framework-release.yml` `build-java-udp-issuer`(`zlink-framework-core` JAR에 넣는 UDP issuer. linux-x64·linux-arm64·macos-arm64·windows-x64), `build-java`(만들기), `check-java-native`(그 JAR로 네 플랫폼에서 connect token 열기), `publish-java`(서명·업로드) | Maven Central |
| Framework Node | `framework/languages/node`에서 `npm ci && npm run build`; http-client 로컬 tgz는 `scripts/local-package/http-client/build-wsl.sh node`; 게이트 `npm run verify:ci`, 릴리스 게이트 `verify:release` | `framework-node.yml`(검증), `framework-release.yml` `build-node`(pack), `publish-node`(publish) | npm |
| 버전 동기화 | `scripts/local-package/sync-version.py --write` 또는 `build-wsl.sh --sync-versions` / `--verify-versions` | 각 릴리스 job이 태그·`VERSION`·manifest 일치를 검증 | — |
| 통합 게이트 | `scripts/gate/{rebuild-dev,framework-gate,bindings-gate,cross-language-e2e}.sh <tag>` ([설명](../../scripts/gate/README.md)) | CI 워크플로우는 이 가운데 일부만 플랫폼 matrix로 수행. C++의 언어 사이 시험(`framework/languages/cpp/cross-language/run_cross_language_smoke.sh`), 예제 프로젝트 안의 시험, .NET `SampleRegressionTests`는 로컬 게이트에만 있다 | `zlink-work/gates/<tag>/` |
| 성능 측정 | `scripts/perf/perf-ticket.sh submit …` (티켓 큐, `perf-queue-runner.sh`) | CI에서는 하지 않음 | `.artifacts/perf-queue/`, `doc/perf/perf/` |
| CI 보조 | `.github/actions/msvc-env`(Windows MSVC 환경), `scripts/ci/dotnet-test.sh`, `scripts/ci/core-ctest.py`(Linux, Windows, macOS의 Core 시험. 제외 목록은 `core/tests/ci-exclusions.txt`) | 워크플로우가 호출 | — |
| 워크플로우 | `.github/workflows/`: `build.yml`, `bindings-release.yml`, `release-dotnet.yml`, `framework-release.yml`, `framework-cpp.yml`, `framework-node.yml`, `framework-dotnet.yml`, `pr-verify.yml`, `docs.yml`, (legacy) `core-conan-release.yml` | — | — |

## 3. 배포 순서

번호 규칙과 호환 관계는 [버전 정책](./versioning.ko.md)이 소유한다. 원본은 `VERSION`(Core),
`bindings/<language>/VERSION`, `framework/languages/<language>/VERSION`이며
`scripts/local-package/sync-version.py --write`가 각 원본의 manifest와 pin을 맞춘다. 언어별 순서는 항상
**Core → 해당 binding → 해당 framework**다. framework 패키지는 공개된 binding 패키지를 pin으로
참조하므로 순서 역전은 허용하지 않는다.

1. Core: `VERSION` 갱신, `core/CHANGELOG.md` 절 추가, `core/vX.Y.Z` 태그 push, 그 ref로
   `build.yml` dispatch. Release 자산과 `checksums.txt`, `release-provenance.txt`를 확인한다.
2. Bindings: 대상 언어 VERSION을 갱신하고 `sync-version.py --write` 후 `<language>/vX.Y.N` 태그를
   push한다(`bindings-release.yml`, .NET은 `release-dotnet.yml`). 각 job은 선택 언어 VERSION과
   checkout의 `VERSION`·Core 소스가 태그와
   정확히 같은지 검증하고, Core 릴리스 아카이브(`scripts/local-package/core/fetch-release.sh`)를 받아
   빌드·테스트·패키징한다. CI에서 Core를 다시 빌드하지 않는다.
3. Location 서버: `framework/location-server/VERSION`을 갱신하고 `sync-version.py --write`를 실행한다. 샘플의
   `location-server-image.txt`와 템플릿의 `TEMPLATE_VERSIONS`가 이 값을 따른다. `location-server-release.yml`을
   `publish_registry=true`로 띄운다. 샘플과 tutorial이 이 image를 받으므로 Framework보다 먼저 게시한다. 서버가 바뀌지
   않았으면 건너뛴다.
4. Framework: 대상 언어 VERSION을 갱신하고 `framework-<language>/vA.B.C` 태그를 push한다.
   네 언어를 함께 낼 때도 언어마다 태그를 하나씩 push하고, 공통 태그 `framework/vA.B.C`는 쓰지 않는다.
   workflow는 공통 태그를 받으면 C++도 함께 내는데, C++의 예제(`bootstrap.cmake`)와 설치 문서는
   `framework-cpp/vA.B.C`의 GitHub Release에서만 묶음을 받기 때문이다.
   Framework Node의 릴리스 사전 검사는 `sync-unity-webgl-package.mjs --check`만 실행해 Unity WebGL jspre의 일치 여부를 확인한다.
   `npm ci` 전에 `bash scripts/local-package/build-wsl.sh node`와 `bash scripts/local-package/http-client/build-wsl.sh node`를 차례로 실행해 binding·http-client 로컬 tgz를 만든다.
   검사 전에 `framework/languages/node`에서 `npm ci && node scripts/esbuild-bundle.mjs packages/stream-connector/src/index.ts --bundle --format=iife --global-name=ZlinkStreamConnectorBundle --platform=browser --target=es2019 --supported:bigint=true --outfile=packages/stream-connector/dist/browser/index.global.js`로 브라우저 IIFE 번들을 만든다.
   C++·Node·JVM은 `framework-release.yml`, .NET은 `release-dotnet.yml`이 해당 언어 패키지만
   배포한다. 워크플로우는 pin한 binding 패키지가 레지스트리에서 실제로 제공될 때까지 기다린다.
   `framework-release.yml`은 게시할 때 `framework/languages/<language>/location-server-image.txt` 파일이 존재하는 언어에 한해 그 Location 서버 image를 로그인 없이 받을 수 있는지 먼저 확인하고, 받지 못하면 중단한다(현재 `framework/languages/java/location-server-image.txt`만 존재하므로 `cpp`·`node` 단독 게시 시에는 건너뛴다).
   Framework를 게시하는 실행(태그 push, 또는 `publish_registry=true`로 띄운 `framework-release.yml`과 `release-dotnet.yml` target `framework`)은
   먼저 예제 저장소 열하나(언어 다섯, 게임 엔진 쪽 여섯) 모두에 쓸 수 있는지 `git push --dry-run`으로
   확인한다. 하나라도 안 되면 게시하는 job이 시작하지 않는다. 손으로 확인할 때는
   `gh workflow run examples-mirror.yml -f check_only=true`를 쓴다. dry-run은 commit을 보내지 않고 ref도 바꾸지
   않으므로, 예제 저장소의 branch 보호 규칙이 막는 경우는 보이지 않는다.
   C++는 태그 전에 릴리스 브랜치에서 레시피를 쓴다(#1941). 버전 갱신을 커밋한 뒤
   `scripts/dev/release-check.sh --write framework cpp A.B.C`를 실행하고, 바뀐 레시피를 커밋한 다음
   그 커밋에 태그를 건다. 이 명령은 `framework/languages/cpp/scripts/package-source.py`로 그 커밋의
   소스 아카이브를 만들고, 버전·SHA512·sha256을 `vcpkg/ports/zlink-framework`와
   `framework/languages/cpp/packaging/conan`에 쓴다. `conandata.yml`에는 이 릴리스의 항목 하나만 남긴다.
   아카이브는 커밋에서 바이트 단위로 재현되고 `packaging/`을 담지 않으므로 레시피 커밋이 아카이브를
   바꾸지 않는다. `framework-release.yml`은 `release-check.sh`를 호출하지 않는다. 대신 `packages-cpp` job이
   `cpp-packages-check.yml`을 호출해 `write-recipes.py`로 prebuilt archive 기반 레시피 묶음(`cpp-recipes`
   artifact)을 생성하고 검증하며, `publish-cpp` job이 이를 GitHub Release에 첨부한다.

   > **태그는 한 번에 세 개까지만 push한다.** GitHub은 한 push에 태그가 셋을 넘으면
   > workflow 이벤트를 만들지 않는다. 태그는 정상적으로 생기므로 겉보기에는 성공이고,
   > `gh run list`를 보지 않으면 아무것도 돌지 않은 것을 모른다. 네 언어를 낼 때는
   > 태그를 하나씩 push한다. 이미 셋을 넘겨 밀었다면 원격 태그를 지우고 다시 밀어야
   > 이벤트가 생긴다(0.12.0에서 실제로 겪었다).

5. Conan·vcpkg(Core·binding C++): **릴리스가 끝나면 `sync-recipes` job이 `release-check.sh --write`로
   `conandata.yml`과 `portfile.cmake`를 갱신해 `release-recipes/core-vX` 브랜치를 push한다**.
   저장소 설정이 Actions의 PR 생성을 막으므로 그 브랜치를 `main`으로 PR로 여는 일은 릴리스 담당 봇이 한다
   (Issue #378, PM 판정 2026-12-14). 사람이 할 일은 그 PR의 값을 확인하고 merge하는 것이다. 값은 릴리스 자산의 해시라
   태그가 나온 뒤에만 계산할 수 있으므로 이 단계는 4번 뒤에 온다. Framework C++ 레시피는 4번에서
   태그 전에 쓴다.
   upstream 저장소(`microsoft/vcpkg`·`conan-io/conan-center-index`)에 PR을 내는 것은 여전히
   사람이 한다. 초안 본문은 `doc/building/pr-drafts/`에 있다.
6. Node lockfile: Framework Node를 게시한 뒤 `framework/languages/node/perf`와
   `framework/languages/node`의 `tutorial`·`tutorial/StreamClient`·`tutorial/HttpClient`·
   `quickstart`에서 `npm install --package-lock-only`로 lockfile을 다시 만들어 `main`에 넣는다.
   릴리스 bump는 `package.json`만 올리며, 새 버전을 가리키는 lockfile은 패키지가 게시된 뒤에만
   만들 수 있다(#1002). 따라서 이전 릴리스의 게시 뒤 lock 재생성 여부는 새 릴리스 bump를 시작할 때
   `main`에서 `python3 scripts/local-package/sync-version.py --check --check-node-locks`로 별도 확인한다.
   이 검사는 게시 뒤 동기화 상태를 확인하므로 릴리스 준비 PR에서 실행하는 기본 `--check`에는 포함하지 않는다.
7. 출시 가지에서만 고친 것: 게시한 날 `main`에 PR로 올리고, 다음 출시를 시작하기 전에 병합한다. 문서도 같다. 빠뜨리면
   `main`에서 내는 다음 판이 이미 고친 동작을 되돌린다. 출시를 시작할 때 `git fetch origin` 뒤 앞 출시 가지마다
   `git cherry -v origin/main origin/release/<이름>`을 돌린다. `+`로 시작하는 줄은 같은 patch가 `main`에 없는 커밋이다.
   버전 커밋과 충돌을 풀어 옮긴 커밋도 나오므로, 줄마다 그 변경이 지금의 `main`에 있는지 확인한다.

dispatch 예시:

```bash
gh workflow run build.yml --ref core/v0.17.5 -f libzlink_version=0.17.5
gh workflow run bindings-release.yml -f target=node -f version=0.17.7 -f create_release=true -f publish_registry=true
gh workflow run release-dotnet.yml -f target=binding -f version=0.17.7 -f publish_registry=true
gh workflow run location-server-release.yml --ref release/0.37.0 -f publish_registry=true
gh workflow run framework-release.yml -f target=node -f version=0.11.1 -f publish_registry=true
gh workflow run release-dotnet.yml -f target=framework -f version=0.11.1 -f publish_registry=true
```

`framework-release.yml`과 `release-dotnet.yml`은 `publish_registry=true`를 주지 않으면 아무것도 게시하지 않는다.
C++는 이 실행에서도 전체 시험이 실행되고, 네 플랫폼을 모두 만들면 그 파일로 예제까지 실행한다. 태그 push는 언제나 게시한다.
게시하지 않는 실행(`publish_registry=false` 또는 일일 `schedule`)에서 .NET·Node·JVM Framework는 현재 커밋의
binding을 직접 빌드해 사용한다. 레지스트리(nuget.org, npm, Maven Central)의 공개 binding은 게시하는 실행에서만
기다려 사용한다.

## 4. 채널별 동작 방식

- **GitHub Release**: `softprops/action-gh-release`가 태그별 Release를 만들고 자산을 올린다.
  Core Release 노트는 `core/CHANGELOG.md`의 해당 절에서 자동 추출한다.
  Framework Node는 태그 push 시 `release-unity` job이 `com.zlink.stream-connector.webgl-*.tgz`를,
  Framework .NET은 태그 push 시 `release-network-sync-unity` job이 `com.zlink.network-sync-*.tgz`를 각 태그의
  Release에 첨부한다.
  Framework C++는 태그로 낸다. `workflow_dispatch`에 `publish_registry=true`를 주어 게시할 때도
  `framework-release.yml`은 `framework-cpp/v<A.B.C>` 태그를 fetch하므로 태그가 없으면 실패하며,
  dispatch 게시는 게시 후의 tutorial 확인(`framework-tutorial.yml`)과 예제 저장소 미러를 실행하지 않는다.
  게시하는 실행은 언제나 네 플랫폼을 모두 올린다. 전체 시험(`framework-cpp.yml`의 `full`)과, 올릴 파일로 돌린
  quickstart·tutorial·샘플 7개(Linux x64, Windows x64)가 모두 성공해야 게시한다. `cpp_platform`에서 하나를 고르는 것은 게시하지
  않는 실행에서만 되고, 그 실행은 예제를 돌리지 않는다. 네 플랫폼의 파일 가운데 일부만 올라가고 실패했으면
  같은 실행에서 실패한 job만 다시 돌린다. 같은 파일을 다시 올린다.
- **npm**: 토큰 없이 OIDC로 게시한다(`npm publish --provenance --access public`). npmjs.com에서
  패키지마다 Trusted Publisher(GitHub 조직 `zlinksystems`, 저장소 `zlink`, 워크플로우 파일명)가 등록돼
  있어야 한다. binding은 `bindings-release.yml`, framework는 `framework-release.yml`이다.
  framework는 `build-node`가 만든 tarball을 `publish-node`가 그대로 게시한다.
  binding은 `release-node`가 만든 tarball을 네 플랫폼에서 설치해 요청 하나를 주고받은 뒤(`verify-node-package`)
  `publish-node`가 그대로 게시한다. 한 플랫폼이라도 실패하면 게시하지 않는다.
  Trusted Publishing은 이미 npm에 있는 패키지에만 된다. 그래서 새 패키지는 출시 전에 첫 판을 npm 계정으로
  손으로 올리고 Trusted Publisher를 등록한다. 새로 등록한 것은 2일 안에 그것으로 한 번
  게시에 성공해야 하고, 아니면 만료되어 다시 등록해야 한다([npm 문서](https://docs.npmjs.com/trusted-publishers)). `framework-release.yml`은 Node를
  게시할 때 먼저 모든 패키지 이름이 npm에 있는지 본다. 없는 이름이 있거나 npm에 물어보지 못하면 그 실행의 어느
  언어도 게시하지 않는다.
  `setup-node`의 `registry-url`은 쓰지 않는다(빈 `_authToken`이 생겨 404가 난다).
- **Maven Central**: sources·javadoc·서명을 포함한 bundle을 `*/scripts/upload-central-bundle.sh`가
  Central Portal Publisher API에 `publishingType=AUTOMATIC`으로 올린다. binding은 Gradle이 서명(in-memory GPG)하고,
  framework는 `build-java`가 서명 없이 만든 것을 `publish-java`에서 이 script가 `gpg`로 서명하고 묶는다.
  binding은 `release-java`가 만든 jar로 네 플랫폼의 빈 폴더에서 요청 하나를 주고받은 뒤(`verify-java-package`)
  `publish-java`가 그 jar를 다시 만들지 않고 게시한다. 한 플랫폼이라도 실패하면 게시하지 않는다.
  검증을 통과하면 사람 클릭 없이 공개된다. 상태는
  `POST https://central.sonatype.com/api/v1/publisher/status?id=<deployment>`로 조회한다.
  framework는 `publish-java` 전에 `check-java-native`가 만들어진 `zlink-framework-core` JAR로 네 플랫폼에서 connect
  token을 연다. 한 플랫폼이라도 실패하면 게시하지 않는다.
- **nuget.org**: `NuGet/login@v1`이 발급한 단기 토큰으로 push한다. 정책 `zlink-dotnet-release`는
  워크플로우 파일명 `release-dotnet.yml`에 묶여 있어 다른 워크플로우에서는 push할 수 없다.
  패키지 ID는 `Zlink`·`Zlink.*`다(`Systems.` 접두어는 nuget.org에서 타인에게 예약돼 있다).
  snupkg는 패키지 검증 뒤에야 수락되므로 binding은 최대 30회, Framework는 최대 15회 재시도하고 실패해도 릴리스를 막지 않는다.
- **ghcr.io(Location 서버)**: `location-server-release.yml`은 시험한 두 image를 그대로 올리고, 마지막에 버전 tag가 둘을
  가리키게 한다. 중간에 실패하면 버전 tag가 없으므로 실패한 job만 다시 돌린다. 이미 있는 버전에는 아무것도 올리지
  않는다. digest는 실행의 요약에 남는다. `publish_registry`를 켜지 않으면 만들고 시험만 한다.
  이 버전이 없다는 답을 registry에서 받지 못하면 버전 tag를 쓰지 않고 멈춘다.
  처음 올린 package는 비공개다. 조직 소유자가 package 설정에서 공개로 바꾼 뒤 실패한 `check-public` job을 다시 돌린다.
- **ConanCenter·vcpkg**: 바이너리가 아니라 레시피만 등록한다. 사용자가 설치할 때 GitHub Release의
  source tarball을 받아 해시를 검증하고 직접 빌드한다. 머지는 upstream 유지관리자가 한다.

## 5. 레지스트리 전파와 재시도

게시 직후 레지스트리는 metadata를 먼저 보이고 실제 파일은 몇 분 뒤에 제공한다(npm tarball 약 3분,
nuget flatcontainer는 validation 뒤). 게시 전 binding 대기 단계는 언어별로 다르다: npm(`framework-release.yml`)과 NuGet(`release-dotnet.yml`)은 pin된 binding tarball/nupkg가 제공될 때까지 60초 간격으로 최대 45회 기다리고, Java(`scripts/ci/java-published-binding.sh`)는 POM·module·JAR 파일마다 최초 요청을 보낸 뒤 전체 파일이 60초 간격의 재시도 기회 9회를 공유한다. 게시 후 tutorial 대기 단계는
모두 30초 간격으로 확인한다: `wait-tutorial-node`는 npm tarball 최대 45분 뒤 engine-server NuGet 최대 30분,
`wait-tutorial-java`·`wait-tutorial-dotnet`·`wait-tutorial-cpp`는 최대 30분 기다린다. nuget.org와
Framework의 npm 게시는 이미 있는 버전을 건너뛰므로, 일부 패키지만 실패했을 때 같은 버전으로
`publish_registry=true`를 주어 다시 dispatch하면 남은 것만 올라간다. Maven Central은 모든 artifact를 묶음
하나로 올리고, C++의 GitHub Release는 다시 올린 것과 이름이 같은 파일만 바뀐다.

## 6. 배포 후 확인

```bash
curl -sI https://registry.npmjs.org/@zlink-systems/zlink/-/zlink-0.17.5.tgz | head -1
curl -sI https://api.nuget.org/v3-flatcontainer/zlink/0.17.5/zlink.0.17.5.nupkg | head -1
curl -sI https://repo1.maven.org/maven2/systems/zlink/zlink/0.17.5/zlink-0.17.5.pom | head -1
gh release view core/v0.17.5 --json assets -q '.assets[].name'
```

네 언어 Framework 패키지별 HTTP 200, Unity UPM 첨부, C++ `.sha256` 검증, Examples 미러 확인 명령은
[Framework 출시 실행 체크리스트](./release-checklist.ko.md)에 있다.

`framework-release.yml`과 `release-dotnet.yml`의 실행은 마지막 job `Judge the release result`(`release-result`)가
성공해야 끝난 것이다. 그 job은 고른 대상과 실행의 종류(게시, 태그 push)에 필요한 job이 모두 성공했는지 본다.
필요한 job이 건너뛰어졌거나, 어느 job이든 실패하거나 취소됐으면 실패다. 필요한 job의 표는
`scripts/ci/release-result.py`에만 있다.

Framework 게시 뒤에는 다섯 언어의 템플릿이 게시된 package로 빌드되고 e2e가 통과하는지 확인한다.
게시 전의 템플릿 검사는 이 커밋에서 만든 package(`source=local`)를 쓰므로, 다음 릴리스 API를
따르는 main 템플릿과 게시된 package의 일치는 이 단계에서만 확인된다([#5308](https://github.com/zlink-systems/zlink/issues/5308)).

```bash
gh workflow run framework-templates.yml --ref main -f source=public
```

## 7. 지원 플랫폼과 런타임 요구

| 플랫폼 | Core 릴리스 | Framework C++ prebuilt | Node prebuild | .NET runtimes | Java | 비고 |
| --- | --- | --- | --- | --- | --- | --- |
| linux-x64 | ✅ | ✅ | ✅ | ✅ | ✅ | ubuntu-24.04, GCC 13, glibc ≥ 2.38 필요 |
| linux-arm64 | ✅ | ✅ | ✅ | ✅ | ✅ | ubuntu-24.04-arm, GCC 13, glibc ≥ 2.38 필요 |
| macos-arm64 | ✅ | ✅ | ✅ | ✅ | ✅ | macos-15(arm64), Xcode 16.4 / Apple Clang. Core도 이 runner에서 빌드하고 시험한다. Framework C++ prebuilt는 macOS 아카이브가 재배치 가능한 Core 릴리스(Core ≥ 1.3) 필요 |
| windows-x64 | ✅ | ✅ | ✅ | ✅ | ✅ | windows-2022, MSVC, Core 아카이브에 OpenSSL DLL 포함 |
| windows-arm64 | ❌ | ❌ | ❌ | ❌ | ❌ | 미지원(2026-09-14 결정) |
| macos-x64 (Intel) | ❌ | ❌ | ❌ | ❌ | ❌ | Core부터 미지원(2026-09-09 결정) |

Java 열의 ✅는 binding JAR와 Framework core JAR가 같은 네 플랫폼을 지원한다는 뜻이지만 담은 native는 다르다. binding
JAR(`systems.zlink:zlink`)는 Core runtime을 `native/linux-x86_64`·`native/linux-aarch64`·`native/darwin-aarch64`·
`native/windows-x86_64`로 담는다. Framework core JAR(`zlink-framework-core`)는 Core runtime을 담지 않고 binding JAR의 것을 쓴다.
대신 Core UDP issuer를 `native/linux-x64`·`native/linux-arm64`·`native/macos-arm64`·`native/win-x64`로 담는다.

`macos-arm64` 사전 빌드 패키지를 사용하려면 Xcode 16.4의 Apple Clang이 필요하다. 공개 헤더가
`std::stop_token`을 사용하므로 설치된 `zlink::framework` CMake target이 소비자의 컴파일·링크 명령
양쪽에 `-fexperimental-library`를 전파한다. CMake target을 사용하지 않는 소비자는 컴파일·링크 명령
양쪽에 `-fexperimental-library`를 직접 추가해야 한다.

Conan pin은 커밋된 lockfile의 recipe revision과 플랫폼 파일의 package ID를 고정하며, runner에서
소스로 빌드한 binary는 실행마다 byte 단위로 동일하지 않다.

## 8. CI(검증) 워크플로우

배포와 별개로 실행되는 검증이다. 대부분의 검증은 요청할 때(`workflow_dispatch`) 실행되고, 일부는 출시 workflow도 호출한다.
`framework-release.yml`과 `release-dotnet.yml`을 포함해 `bindings-pr-check.yml`, `build.yml`,
`framework-cpp-terminators.yml`, `framework-templates.yml`, `pr-verify.yml`은 `cron: '0 18 * * *'`(매일 03:00 KST)로
`main`에서 자동 실행된다.
`pr-verify.yml`은 수동 실행(`workflow_dispatch`)과 일일 예약(`schedule`)으로만 실행된다. `framework-cpp-terminators.yml`은 main으로 가는 PR에서 C++ 공개 헤더나 호출 종결자 목록 등 그 파일의 `paths`에 적힌 것이 하나라도 바뀌면 실행된다.
실행하려면 `gh workflow run <파일> --ref <브랜치>`로 띄운다. 병합은 사람이 결과를 판정한 뒤에 한다(merge queue나 자동 병합은 없다). framework CI는 공개된 binding 패키지와
Core 릴리스 아카이브만 사용한다(C++ 시험과 PR Verify의 Java 시험은 checkout한 Core와 binding을 빌드해 쓴다). e2e는 `cross-language`만 포함한다. 7개 샘플(Bingo·DeliveryDispatch·GameQuest·ShoppingMall·SupportChat·
TicTacToe·ZoneWorld)은 평소의 CI에서 실행하지 않는다. 언어에 따라 CI가 컴파일까지는 한다(예: Java·Kotlin). C++는 게시하기 전에 7개를 모두
실행한다([§4](#4-채널별-동작-방식)). 다른 언어는 아래의 `examples-smoke.yml`이 샘플 일부를 실행하고, 전부는
로컬 gate(`scripts/gate/framework-gate.sh`), 각 언어의 `samples/<name>/run_sample.sh`, Node `npm run test:samples`로 실행한다.

| 워크플로우 | 대상 | 매트릭스 |
| --- | --- | --- |
| `framework-cpp.yml` | C++ framework unit·contract 테스트 | Linux x64, Windows x64. `queue_checks_only`는 Linux만, `windows_only`는 Windows만 실행된다. 둘을 함께 켜면 `queue_checks_only`를 따른다 |
| `framework-cpp-main-verify.yml` | 요청하면 `framework-cpp.yml`의 Linux job을 실행한다. main ref에서 성공하면 main vcpkg cache도 저장한다. 컴파일 결과는 러너의 디스크에 남는다 | Linux x64 |
| `framework-dotnet.yml` | .NET framework unit·contract·stream connector 테스트 | 4 RID(win-x64·linux-x64·linux-arm64·osx-arm64) × net8.0 Debug / net10.0 Release |
| `framework-node.yml` | Node framework gate, Chromium STREAM e2e, Node↔.NET cross-language smoke | 4 플랫폼(win-x64·linux-x64·linux-arm64·darwin-arm64) × Node 20/22 |
| `pr-verify.yml` | Core ctest, Core 정적 라이브러리의 공개 표면, C++·Python binding smoke, Java framework unit·contract 테스트, Node framework 빌드·형 검사, .NET framework 빌드, Windows x64 정적 계약, Framework 소스 형식. 바뀐 파일을 쓰는 job만 실행된다(아래) | ubuntu-24.04, Windows 정적 계약만 windows-2022 |
| `build.yml` | Core 빌드·검증(릴리스 겸용) | 4 플랫폼 |
| `framework-tutorial.yml` | tutorial·quickstart를 **publish된 패키지로, publish 뒤에** 검증한다. `framework-release.yml`·`release-dotnet.yml`이 registry index(npm tarball은 30초 간격 최대 45분 + engine-server NuGet 30초 간격 최대 30분, Maven Central pom·nuget flatcontainer·GitHub Release asset은 30초 간격 최대 30분)를 확인한 뒤 `workflow_call(language)`로 호출한다. C++는 태그 push에서만 호출한다. PR·main push로는 실행되지 않는다 — 게시 전 API를 쓰는 변경은 릴리스 전까지 실패할 수밖에 없다(#997). 그 밖에는 수동 실행 | ubuntu-24.04 4언어 |
| `framework-templates.yml` | 장르 템플릿 빌드와 Docker e2e. 요청할 때 `source=public`(게시 뒤 확인, §6)이나 `source=local`(이 커밋의 package)을 고른다 | ubuntu-24.04 5언어 |
| `examples-smoke.yml` | 내보낸 examples tree를 checkout 없는 job에서 README 명령만으로 빌드·실행(quickstart, tutorial 기동·검증, 샘플. C++는 샘플 7개 모두). 게시 전에 `framework-release.yml`(`examples-node`, `examples-java`, `examples-cpp`)과 `release-dotnet.yml`(`examples-dotnet`)이 네 언어 모두 호출하고, `examples-mirror.yml`이 push 전에 게시된 패키지로 호출한다. 요청하면 고른 태그로도 실행된다 | ubuntu-24.04 5언어, windows-2025는 dotnet·node·java·kotlin·cpp, windows-2022는 엔진 서버 빌드 전용 |
| `docs.yml` | 문서 사이트 빌드·배포 | ubuntu |

`framework-java.yml`은 시험을 플랫폼마다 여러 job(묶음)에 나눠 실행한다. 플랫폼마다 어떤 묶음이 있고 무엇을 실행하는지는 `scripts/ci/framework-java-test.sh`의 `layout`이 정하고, `Compare Linux and Windows Java results` job이 묶음의 결과를 합쳐, 결과가 없는 시험 작업이나 두 묶음에서 실행된 시험 클래스가 있으면 실패한다. 묶음마다 올리는 `framework-java-results-<platform>-<group>` artifact는 각 Java 모듈의 `build/test-events/<task>.log`(시험별 STARTED·ENDED와 결과)와 `build/jvm-crashes/<task>/hs_err_pid*.log`(JVM crash 보고서)를 시험 실패 시에도 수집한다.

`pr-verify.yml`은 PR의 base(PR이 없으면 main)와 견줘 바뀐 파일을 쓰는 job만 실행한다. CI와 릴리스 script의 시험은
늘 실행된다. job마다 쓰는 파일은 `scripts/ci/pr_verify_select.py`가 정하고, 고른 것과 건너뛴 것을 까닭과 함께 실행의 요약에 적는다. main에서 띄우거나, `full`을 켜거나, 바뀐 파일을 알 수
없으면 모든 job이 실행된다. `pr-verify.yml` 자체가 바뀌어도 모두 실행된다. 수동 실행(`workflow_dispatch`)과 일일 예약(`schedule`)으로만 실행되며, 브랜치와 PR은
요청할 때만 실행된다. Core의 컴파일 결과는 main에서 실행된 것만 cache에 저장한다.
Node와 .NET의 job은 checkout한 binding 소스로 빌드하고 Core library를 쓰지 않는다. 시험은 `framework-node.yml`과 `framework-dotnet.yml`이 실행한다.

네 언어의 워크플로(`framework-cpp.yml`, `framework-dotnet.yml`, `framework-java.yml`, `framework-node.yml`)는
Windows에서도 빌드하고 테스트한다. `pr-verify.yml`의 Java framework 테스트는 ubuntu job에서만
실행된다. `pr-verify.yml`의 windows-2022 job은 `bindings/tools/verify-windows-x64-contract.ps1`의
정적 계약 검사(PowerShell AST 파싱, 버전 pin, x64 payload 경로, 샘플 runner 인벤토리)만 하고
빌드·테스트는 하지 않는다. 이 공백은 [#367](https://github.com/zlink-systems/zlink/issues/367)이
다룬다.

CI 워크플로우는 ref별 `concurrency`로 같은 브랜치의 새 실행이 진행 중인 run을 취소한다(matrix job
누적과 릴리스 runner 기아 방지). 릴리스 워크플로우는 취소하지 않는다. main의 `pr-verify.yml`도 취소하지 않는다. 실행 중인
것을 끝내고, 그동안 기다린 것 가운데 가장 새 것 하나만 실행한다.
Windows job의 MSVC 환경은 `.github/actions/msvc-env`(composite, Node 런타임 없음)로 잡는다.
.NET 테스트는 `scripts/ci/dotnet-test.sh`가 한 번 실행하며, 실패한 테스트를 재실행하지 않는다.
Framework 단위 테스트의 대부분은 여러 프로세스가 나눠 실행한다. 나누는 규칙은 `scripts/ci/dotnet-test-parts.py`가 정하며,
실행되지 않았거나 두 프로세스에서 실행된 테스트 메서드가 있으면 실패한다.
한 번의 실패도 고칠 결함이다.

## 9. 로컬에서 하는 것과 하지 않는 것

- 로컬: 버전 갱신(`sync-version.py`), CHANGELOG·릴리스 노트 작성, 태그 push, dispatch, 결과 확인,
  Conan/vcpkg 레시피 갱신과 로컬 빌드 검증(`conan create`, `vcpkg install`).
- 하지 않음: `npm publish`, `dotnet nuget push`, Central 업로드, 서명. 모두 워크플로우에서만 한다. 새 npm 패키지의 첫 판만 손으로 올린다.
  secret 값은 GitHub repository secret에만 있고 문서·로그에는 이름만 적는다.

## 10. 관련 기록

- [Framework 출시 실행 체크리스트](./release-checklist.ko.md)
- [패키징 절차](./packaging.ko.md)
- [릴리스 노트](./release-notes/)
- [PR 초안](./pr-drafts/) — ConanCenter #30935, vcpkg #53846
