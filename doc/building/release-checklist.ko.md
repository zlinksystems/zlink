[English](./release-checklist.md) | [한국어](./release-checklist.ko.md)

# Framework 출시 실행 체크리스트

이 문서는 C++, .NET, Java·Kotlin, Node Framework를 출시할 때 사전 점검부터 비게시 전체 검증, 언어별 단일 태그 push, 게시 후 검증, 후속 작업까지 순서대로 수행하는 실행 목록이다. 워크플로우 구조와 채널별 인증 방식은 [빌드·배포 파이프라인](./release-pipeline.ko.md), 버전 규칙은 [버전 정책](./versioning.ko.md)이 소유한다.

아래 명령에서는 다음 변수를 현재 출시 대상으로 치환한다.

```bash
V=<A.B.C>          # Framework 출시 버전 (예: 0.37.0)
CORE_V=<X.Y.Z>     # Core 출시 버전 (예: 1.34.4)
BINDING_V=<X.Y.N>  # Binding 출시 버전 (예: 1.34.4)
```

---

## 1. 금지 사항

출시 과정 전체에서 다음 사항을 금지한다.

- [ ] **한 번에 태그 3개 초과 push 금지**: GitHub은 한 push에 태그가 3개를 넘으면 workflow 이벤트를 만들지 않는다. 태그가 생성되어 성공처럼 보여도 실행이 생성되지 않으므로, 네 언어는 태그를 하나씩 push하고 매번 `gh run list`로 실행 생성을 확인한다.
- [ ] **공통 태그 `framework/v<A.B.C>` push 금지**: C++ 예제(`bootstrap.cmake`)와 설치 문서는 `framework-cpp/v<A.B.C>` GitHub Release에서만 archive를 받는다.
- [ ] **목표 버전 갱신 전 `release-dotnet.yml` 수동 실행 금지**: `framework/languages/dotnet/VERSION`을 목표 버전으로 갱신하기 전에는 `workflow_dispatch`로 실행하지 않는다.
- [ ] **출시 승인 전 `publish_registry=true` 실행 및 태그 push 금지**: 사전 검증에서는 비게시 실행(`publish_registry=false` 또는 일일 `schedule`)만 사용한다.
- [ ] **로컬에서 직접 publish·서명 금지**: `npm publish`, `dotnet nuget push`, Maven Central 업로드, GPG 서명은 GitHub Actions 워크플로우에서만 수행한다. npm에 아직 없는 신규 패키지의 첫 판 수동 게시만 예외다.
- [ ] **`setup-node`의 `registry-url` 사용 금지**: 빈 `_authToken`이 생성되어 npm OIDC Trusted Publishing이 HTTP 404로 실패한다.
- [ ] **단일 `cpp_platform` 선택 상태로 게시 실행 금지**: `framework-release.yml`은 `publish_registry=true`와 단일 `cpp_platform` 조합을 거부한다.
- [ ] **`release-result` 확인 전 완료 판정 금지**: `Judge the release result`(`release-result`) job이 `success`여야 해당 실행이 완료된 것이다. 실패·취소·필수 job 건너뜀이 있으면 완료로 처리하지 않는다.
- [ ] **비밀값 출력 금지**: secret 값(`MAVEN_CENTRAL_*`, `SIGNING_*`, `EXAMPLES_MIRROR_KEY_*`, `ZLINK_RUNNER_STATUS_TOKEN`)은 문서·로그·보고서에 기록하지 않는다.

---

## 2. 사전 조건 확인

### 2.1 Core·Binding·Location 서버 선행 조건

언어별 배포 순서는 항상 **Core → 해당 binding → 해당 framework**다.

- [ ] **이전 출시 가지 역병합 누락 확인**:
  ```bash
  git fetch origin
  git cherry -v origin/main origin/release/<이전_출시_가지>
  ```
  `+`로 시작하는 커밋은 같은 patch가 `main`에 없는 항목이다. 버전 커밋과 충돌을 풀어 옮긴 커밋도 함께 나오므로 항목마다 `main` 반영 여부를 확인한다.
- [ ] **Core GitHub Release 자산 확인**:
  ```bash
  gh release view "core/v${CORE_V}" --json assets -q '.assets[].name'
  ```
  4개 지원 플랫폼(`linux-x64`, `linux-arm64`, `macos-arm64`, `windows-x64`) archive, source tarball, `checksums.txt`, `release-provenance.txt`가 있는지 확인한다.
- [ ] **Binding 레지스트리 및 GitHub Release 공개 확인**:
  ```bash
  curl -sI "https://registry.npmjs.org/@zlink-systems/zlink/-/zlink-${BINDING_V}.tgz" | head -1
  curl -sI "https://api.nuget.org/v3-flatcontainer/zlink/${BINDING_V}/zlink.${BINDING_V}.nupkg" | head -1
  curl -sI "https://repo1.maven.org/maven2/systems/zlink/zlink/${BINDING_V}/zlink-${BINDING_V}.pom" | head -1
  gh release view "cpp/v${BINDING_V}" --json assets -q '.assets[].name'
  ```
  레지스트리 응답이 모두 HTTP `200`인지 확인한다.
- [ ] **이전 릴리스 Node 소비자 lockfile 동기화 확인**:
  ```bash
  python3 scripts/local-package/sync-version.py --check --check-node-locks
  ```
  기본 `--check`에는 포함되지 않으므로 별도로 확인한다.
- [ ] **Location 서버 이미지 공개 확인**:
  ```bash
  bash scripts/location-server/image-digest.sh "$(cat framework/languages/java/location-server-image.txt)"
  ```
  Location 서버 버전은 `framework/location-server/VERSION` 기준으로 별도 관리되며 `framework/languages/java/VERSION`과 다를 수 있으므로 `${V}` 대신 `location-server-image.txt`에 기록된 실제 pin을 읽는다. 서버가 변경되었거나 이미지가 미공개이면 Framework 게시 전에 `location-server-release.yml`을 먼저 실행한다. 처음 게시하는 package는 조직 소유자가 공개로 전환한 뒤 실패한 `check-public` job을 재실행한다.
  ```bash
  gh workflow run location-server-release.yml --ref <출시_브랜치> -f publish_registry=true
  ```

### 2.2 버전·manifest·릴리스 노트 동기화

- [ ] **네 언어 Framework `VERSION` 갱신**:
  - `framework/languages/cpp/VERSION`
  - `framework/languages/dotnet/VERSION`
  - `framework/languages/java/VERSION`
  - `framework/languages/node/VERSION`
- [ ] **버전 동기화 실행 및 검증**:
  ```bash
  python3 scripts/local-package/sync-version.py --write
  python3 scripts/local-package/sync-version.py --check
  ```
  다음 manifest와 pin 값이 목표 버전과 일치하는지 확인한다.
  - `framework/languages/cpp/vcpkg.json` (`version-string`)
  - `framework/languages/node/packages/*/package.json` (`version` 및 `@zlink-systems/zlink` pin)
  - `framework/languages/unity/com.zlink.stream-connector.webgl/package.json` (`version`)
  - `plugins/network-sync/connector/unity/com.zlink.network-sync/package.json` (`version`)
  - `framework/languages/java/gradle/libs.versions.toml` (`zlinkBindings`)
  - `framework/languages/cpp/CMakeLists.txt` (`ZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION`, `ZLINK_FRAMEWORK_CPP_ZLINK_CORE_VERSION`)
  - `framework/languages/cpp/packaging/conan/conanfile.py` (`zlink-cpp` 버전)
- [ ] **릴리스 노트 한·영 파일 생성** (`doc/building/release-notes/`):
  - `framework-cpp-<A.B.C>.ko.md`, `framework-cpp-<A.B.C>.md`
  - `framework-dotnet-<A.B.C>.ko.md`, `framework-dotnet-<A.B.C>.md`
  - `framework-java-<A.B.C>.ko.md`, `framework-java-<A.B.C>.md`
  - `framework-node-<A.B.C>.ko.md`, `framework-node-<A.B.C>.md`
- [ ] **Framework Node 브라우저 번들 준비** (로컬 `release-check.sh` 실행 전):
  ```bash
  bash scripts/local-package/build-wsl.sh node
  bash scripts/local-package/http-client/build-wsl.sh node
  (cd framework/languages/node && npm ci && node scripts/esbuild-bundle.mjs \
    packages/stream-connector/src/index.ts \
    --bundle --format=iife --global-name=ZlinkStreamConnectorBundle \
    --platform=browser --target=es2019 --supported:bigint=true \
    --outfile=packages/stream-connector/dist/browser/index.global.js)
  ```
- [ ] **Framework C++ 레시피 사전 커밋** (버전 갱신 커밋 이후, 태그 이전):
  ```bash
  bash scripts/dev/release-check.sh --write framework cpp "${V}"
  ```
  `framework/languages/cpp/scripts/package-source.py`가 만든 `zlink-framework-cpp-<A.B.C>.tar.gz`의 해시로 다음 파일을 갱신하고 커밋한다. `conandata.yml`에는 현재 릴리스 항목 하나만 남긴다.
  - `vcpkg/ports/zlink-framework/vcpkg.json`
  - `vcpkg/ports/zlink-framework/portfile.cmake`
  - `framework/languages/cpp/packaging/conan/conandata.yml`
  - `framework/languages/cpp/packaging/conan/conanfile.py`
- [ ] **네 언어 `release-check.sh` 사전 검사 통과**:
  ```bash
  bash scripts/dev/release-check.sh framework cpp "${V}"
  bash scripts/dev/release-check.sh framework dotnet "${V}"
  bash scripts/dev/release-check.sh framework java "${V}"
  bash scripts/dev/release-check.sh framework node "${V}"
  ```
  - `framework/node`는 `check_unity_webgl_package`까지 통과해야 한다.
  - `framework/cpp`는 레시피 커밋 이후에 통과를 확인한다.
- [ ] **npm Trusted Publishing 사전 확인**:
  `framework-release.yml`의 `NODE_PACKAGES` 목록에 있는 모든 패키지가 npm에 HTTP `200`으로 존재하고 `framework-release.yml`이 Trusted Publisher로 등록되어 있는지 확인한다. 신규 패키지는 첫 판을 수동으로 게시하고 Trusted Publisher를 등록한 뒤 2일 안에 릴리스 게시에 성공해야 만료되지 않는다(로컬 워크플로우가 판정하는 항목이 아닌 npm 레지스트리 정책 주의사항이다. [빌드·배포 파이프라인 §4](./release-pipeline.ko.md#4-채널별-동작-방식) 참고).
  ```bash
  pkgs=$(python3 - <<'PY'
import pathlib, re
text = pathlib.Path(".github/workflows/framework-release.yml").read_text(encoding="utf-8")
m = re.search(r"(?m)^  NODE_PACKAGES:\s*(?:>-?\s*\n((?:    [^\n#]+\n)+)|([^\n#]+))", text)
assert m, "NODE_PACKAGES not found"
print("\n".join((m.group(1) or m.group(2)).split()))
PY
  ) || exit 1
  [ -n "$pkgs" ] || exit 1
  while IFS= read -r p; do
    [ -n "$p" ] || continue
    printf "%-30s " "@zlink-systems/$p"
    curl -sSIL -o /dev/null -w "%{http_code}\n" "https://registry.npmjs.org/@zlink-systems/$p"
  done <<< "$pkgs"
  ```
- [ ] **Examples 미러 저장소 write deploy key 사전 점검 (비게시)**:
  ```bash
  gh workflow run examples-mirror.yml -f check_only=true
  ```
  `examples-mirror.yml`의 `workflow_dispatch` 입력은 `ref`와 `check_only`다. 언어별 미러와 게임 엔진 미러 전체에 대한 `git push --dry-run`이 성공하는지 확인한다. dry-run은 branch 보호 규칙에 따른 push 거부는 검사하지 않는다.
- [ ] **릴리스 전 전수 감사 완료**: 저장소 루트 `AGENTS.md` §3 기준으로 한 결정의 판정자 중복, Execution gate 우회, Core·binding 소유 결정 재구현이 0건인지 확인한다.

---

## 3. 사전 비게시 검증 및 결함 수정

`framework-release.yml`과 `release-dotnet.yml`은 모두 `cron: '0 18 * * *'`(매일 03:00 KST)로 `main`에서 비게시 빌드를 자동 실행한다. 비게시 실행은 현재 커밋의 binding을 직접 빌드해 검증한다.

- [ ] **자동 실행 결과 확인**:
  ```bash
  gh run list --workflow=framework-release.yml --limit 5
  gh run list --workflow=release-dotnet.yml --limit 5
  ```
- [ ] **수동 비게시 전체 검증** (필요 시 출시 대상 ref에서 `publish_registry=false`로 실행):
  ```bash
  RELEASE_REF=<출시_ref>   # 예: main 또는 release/0.37.0
  gh workflow run framework-release.yml --ref "${RELEASE_REF}" -f target=all -f publish_registry=false -f cpp_platform=all
  # framework/languages/dotnet/VERSION을 목표 버전으로 올린 뒤에만 실행
  gh workflow run release-dotnet.yml --ref "${RELEASE_REF}" -f target=framework -f version="${V}" -f publish_registry=false
  ```
- [ ] **확인 대상 job**:
  - `framework-release.yml`: `resolve`, `build-node-native`, `test-node`, `build-node`, `check-node-native`, `examples-node`, `test-java`, `build-java-udp-issuer`, `build-java`, `check-java-native`, `examples-java`, `test-cpp`, `source-scan-cpp`, `source-cpp`, `prebuilt-cpp`, `examples-cpp`, `packages-cpp`, `release-result`
  - `release-dotnet.yml`: `test-dotnet`, `build-framework-dotnet-windows-binding`, `build-framework-dotnet`, `examples-dotnet`, `release-result`
- [ ] **실패 원인 일괄 수정**:
  - 실패한 job이 있으면 첫 실행 로그에서 모든 실패 원인을 한 번에 모은다.
  - 로컬에서 재현·수정·검증한 뒤 PR 하나로 `main`에 병합한다.
  - 수정 내용이 스펙이나 다른 언어에 영향을 주면 네 언어 교차 대조를 확인한다.
  - C++ 소스 파일이 바뀌었다면 `bash scripts/dev/release-check.sh --write framework cpp "${V}"`로 레시피 해시를 다시 맞추고 커밋한다.
- [ ] **최종 비게시 검증 통과 확인**:
  ```bash
  gh run view <run_id> --json headSha,conclusion,jobs \
    -q '{headSha: .headSha, conclusion: .conclusion, failed: [.jobs[] | select(.conclusion != "success" and .conclusion != "skipped") | {name, conclusion}]}'
  ```
  두 워크플로우 모두 `headSha`가 `RELEASE_SHA`와 일치하고, `Judge the release result`(`release-result`)가 `success`인지 확인한다.
- [ ] **출시 승인 확보**: 최종 비게시 검증 결과, 출시 커밋 SHA(`RELEASE_SHA`), 레지스트리 사전 점검 결과, 잔여 이슈를 정리하고 출시 승인을 받는다. 승인 전에는 태그를 생성하거나 push하지 않는다.

---

## 4. 게시 실행 절차 (언어별 단일 태그 push)

출시 커밋(`RELEASE_SHA`)이 확정되고 승인을 받으면 한 번에 태그 하나씩만 생성·push한다. 각 워크플로우의 `release-result`가 `success`로 끝난 것을 확인한 뒤 다음 언어로 넘어간다. C++은 `wait-tutorial-cpp`, `tutorial-cpp`, `mirror-cpp`가 태그 push에서만 실행되므로 태그로 출시한다.

> `examples-mirror.yml`에서 `unity` 미러는 `dotnet`과 `node` 태그가 모두 존재할 때 갱신된다. `.NET` → `Node` 순서로 출시하면 `Node` 완료 시점에 `unity` 미러가 갱신된다.

### 4.1 .NET (`framework-dotnet/v<A.B.C>`)

- [ ] 태그 생성 및 단일 push:
  ```bash
  git tag "framework-dotnet/v${V}" <RELEASE_SHA>
  git push origin "framework-dotnet/v${V}"
  ```
- [ ] 실행 생성 및 모니터링:
  ```bash
  gh run list --workflow=release-dotnet.yml --limit 3
  gh run watch <run_id>
  ```
- [ ] 통과 확인 경로: `check-mirror-access`, `test-dotnet`, `build-framework-dotnet-windows-binding`, `build-framework-dotnet`, `examples-dotnet` → `publish-framework-dotnet` 이후 다음 두 분기가 **병렬**로 실행되고 `release-result`에서 함께 확인된다:
  - 분기 1 (태그 push 전용): `release-network-sync-unity`
  - 분기 2: `wait-tutorial-dotnet` (30초 간격 최대 30분) → `tutorial-dotnet` → `mirror-dotnet`
  - Unity 첨부가 실패해도 tutorial과 미러는 성공할 수 있으므로 반드시 `release-result`에서 두 분기 모두 `success`인지 확인한다.
- [ ] `release-result`가 `success`인지 확인한다. (`.snupkg`는 60초 간격 최대 15회 재시도 후 경고로 끝날 수 있으며 게시 자체를 차단하지 않는다.)

### 4.2 Node (`framework-node/v<A.B.C>`)

- [ ] 태그 생성 및 단일 push:
  ```bash
  git tag "framework-node/v${V}" <RELEASE_SHA>
  git push origin "framework-node/v${V}"
  ```
- [ ] 실행 생성 및 모니터링:
  ```bash
  gh run list --workflow=framework-release.yml --limit 3
  gh run watch <run_id>
  ```
- [ ] 통과 확인 경로: `resolve` (npm 패키지 존재 확인 포함) → `check-mirror-access`, `build-node-native`, `test-node`, `build-node`, `check-node-native`, `examples-node` → `publish-node` 이후 다음 두 분기가 **병렬**로 실행되고 `release-result`에서 함께 확인된다:
  - 분기 1 (태그 push 전용): `release-unity` (`com.zlink.stream-connector.webgl-*.tgz` 첨부)
  - 분기 2: `wait-tutorial-node` (npm 30초 간격 최대 45분 + engine-server NuGet 30초 간격 최대 30분) → `tutorial-node` → `mirror-node`
  - Unity 첨부가 실패해도 tutorial과 미러는 성공할 수 있으므로 반드시 `release-result`에서 두 분기 모두 `success`인지 확인한다.
- [ ] `release-result`가 `success`인지 확인한다.

### 4.3 Java·Kotlin (`framework-java/v<A.B.C>`)

- [ ] 태그 생성 및 단일 push:
  ```bash
  git tag "framework-java/v${V}" <RELEASE_SHA>
  git push origin "framework-java/v${V}"
  ```
- [ ] 실행 생성 및 모니터링:
  ```bash
  gh run list --workflow=framework-release.yml --limit 3
  gh run watch <run_id>
  ```
- [ ] 통과 확인 경로: `resolve` (Location 서버 이미지 공개 확인 포함) → `check-mirror-access`, `test-java`, `build-java-udp-issuer`, `build-java`, `check-java-native`, `examples-java` → `publish-java` → `wait-tutorial-java` (30초 간격 최대 30분) → `tutorial-java` → `mirror-java`, `mirror-kotlin` → `release-result`
- [ ] `release-result`가 `success`인지 확인한다.

### 4.4 C++ (`framework-cpp/v<A.B.C>`)

- [ ] 태그 생성 및 단일 push:
  ```bash
  git tag "framework-cpp/v${V}" <RELEASE_SHA>
  git push origin "framework-cpp/v${V}"
  ```
- [ ] 실행 생성 및 모니터링:
  ```bash
  gh run list --workflow=framework-release.yml --limit 3
  gh run watch <run_id>
  ```
- [ ] 통과 확인 경로: `resolve` → `check-mirror-access`, `test-cpp`, `source-scan-cpp`, `source-cpp`, `prebuilt-cpp` (4개 지원 플랫폼), `examples-cpp`, `packages-cpp` (`cpp-packages-check.yml`, `cpp-recipes` artifact 생성) → `publish-cpp` → `wait-tutorial-cpp` (GitHub Release `linux-x64` prebuilt 30초 간격 최대 30분) → `tutorial-cpp` → `mirror-cpp` → `release-result`
- [ ] `release-result`가 `success`인지 확인한다.

### 4.5 부분 실패 시 재실행

- `.NET` nuget.org와 `Node` npm은 이미 게시된 버전을 건너뛴다. 같은 버전으로 `publish_registry=true` dispatch하면 남은 패키지만 게시한다. 다만 `publish_registry=true` dispatch는 태그 push 전용 Unity UPM 첨부 job(`release-network-sync-unity`, `release-unity`)을 건너뛰므로, Unity UPM 첨부가 실패한 경우에는 해당 **태그 실행**에서 실패한 job을 재실행한다.
- `C++` GitHub Release는 `overwrite_files: true`이므로 실패한 job만 재실행하면 같은 파일을 덮어쓴다.
- `Java` Maven Central은 전체 `artifact_ids`를 단일 bundle로 업로드하므로 실패 원인을 해결한 뒤 재실행한다.

---

## 5. 게시 후 검증

### 5.1 .NET (nuget.org 및 GitHub Release)

`.github/workflows/release-dotnet.yml`의 `DOTNET_PACKAGES`와 `build-framework-dotnet` job의 추가 `dotnet pack` 프로젝트에서 패키지 목록을 읽고, 각 `.csproj`의 `<PackageId>`(없으면 프로젝트 파일명)를 소문자로 변환해 조회한다.

```bash
pkgs=$(python3 - <<'PY'
import pathlib, re, xml.etree.ElementTree as ET
wf = pathlib.Path(".github/workflows/release-dotnet.yml").read_text(encoding="utf-8")
m = re.search(r"(?m)^  DOTNET_PACKAGES:\s*(?:>-?\s*\n((?:    [^\n#]+\n)+)|([^\n#]+))", wf)
assert m, "DOTNET_PACKAGES not found"
projs = [pathlib.Path(f"framework/languages/dotnet/src/{n}/{n}.csproj") for n in (m.group(1) or m.group(2)).split()]
jm = re.search(r"(?ms)^  build-framework-dotnet:\n(.*?)(?=^  [a-z]|\Z)", wf)
assert jm, "build-framework-dotnet job not found"
for p in re.findall(r'dotnet pack\s+"?([^"\s]+\.csproj)"?', jm.group(1)):
    if "$" not in p:
        projs.append(pathlib.Path(p))
for p in projs:
    root = ET.parse(p).getroot()
    pid = next((e.text.strip() for e in root.iter() if e.tag.rsplit("}", 1)[-1] == "PackageId" and e.text), p.stem)
    print(pid.lower())
PY
) || exit 1
[ -n "$pkgs" ] || exit 1
while IFS= read -r id; do
  [ -n "$id" ] || continue
  printf "%-40s " "$id"
  curl -sIL -o /dev/null -w "%{http_code}\n" "https://api.nuget.org/v3-flatcontainer/${id}/${V}/${id}.${V}.nupkg"
done <<< "$pkgs"
gh release view "framework-dotnet/v${V}" --json assets -q '.assets[].name'
```

- [ ] 위 NuGet 패키지 모두 HTTP `200` 확인
- [ ] GitHub Release `framework-dotnet/v<A.B.C>`에 `com.zlink.network-sync-<A.B.C>.tgz` 첨부 확인

### 5.2 Node (npm 및 GitHub Release)

`.github/workflows/framework-release.yml`의 `NODE_PACKAGES`에서 패키지 목록을 읽어 조회한다.

```bash
pkgs=$(python3 - <<'PY'
import pathlib, re
text = pathlib.Path(".github/workflows/framework-release.yml").read_text(encoding="utf-8")
m = re.search(r"(?m)^  NODE_PACKAGES:\s*(?:>-?\s*\n((?:    [^\n#]+\n)+)|([^\n#]+))", text)
assert m, "NODE_PACKAGES not found"
print("\n".join((m.group(1) or m.group(2)).split()))
PY
) || exit 1
[ -n "$pkgs" ] || exit 1
while IFS= read -r p; do
  [ -n "$p" ] || continue
  printf "%-32s " "@zlink-systems/$p"
  curl -sIL -o /dev/null -w "%{http_code}\n" "https://registry.npmjs.org/@zlink-systems/${p}/-/${p}-${V}.tgz"
done <<< "$pkgs"
gh release view "framework-node/v${V}" --json assets -q '.assets[].name'
```

- [ ] 위 npm tarball 모두 HTTP `200` 확인
- [ ] GitHub Release `framework-node/v<A.B.C>`에 `com.zlink.stream-connector.webgl-<A.B.C>.tgz` 첨부 확인

### 5.3 Java·Kotlin (Maven Central)

`.github/workflows/framework-release.yml`의 `publish-java` job이 호출하는 `framework/languages/java/scripts/upload-central-bundle.sh`의 `artifact_ids`에서 목록을 읽어 조회한다.

```bash
pkgs=$(python3 - <<'PY'
import pathlib, re
text = pathlib.Path("framework/languages/java/scripts/upload-central-bundle.sh").read_text(encoding="utf-8")
m = re.search(r"(?m)^artifact_ids=\((.*?)\)", text, re.S)
assert m, "artifact_ids not found"
for line in m.group(1).splitlines():
    item = line.split("#", 1)[0].strip()
    if item:
        print(item)
PY
) || exit 1
[ -n "$pkgs" ] || exit 1
while IFS= read -r id; do
  [ -n "$id" ] || continue
  printf "%-40s " "$id"
  curl -sIL -o /dev/null -w "%{http_code}\n" "https://repo1.maven.org/maven2/systems/zlink/${id}/${V}/${id}-${V}.pom"
done <<< "$pkgs"
```

- [ ] 위 Maven Central POM 모두 HTTP `200` 확인

### 5.4 C++ (GitHub Release 자산 및 SHA256 검증)

```bash
gh release view "framework-cpp/v${V}" --json assets -q '.assets[].name'

(
  set -euo pipefail
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  gh release download "framework-cpp/v${V}" --dir "$tmp" --pattern "zlink-framework-cpp-${V}*.tar.gz*"
  cd "$tmp"
  sha256sum -c "zlink-framework-cpp-${V}.tar.gz.sha256"
  for p in linux-x64 linux-arm64 macos-arm64 windows-x64; do
    sha256sum -c "zlink-framework-cpp-${V}-${p}.tar.gz.sha256"
  done
)
```

- [ ] `zlink-framework-cpp-<A.B.C>.tar.gz` 및 `.sha256` 존재·해시 일치
- [ ] 4개 지원 플랫폼 prebuilt `.tar.gz` 및 `.sha256` 존재·해시 일치
- [ ] `zlink-framework-cpp-<A.B.C>-recipes.tar.gz` 첨부 확인

### 5.5 Examples 미러 저장소 확인

```bash
for repo in \
  zlink-cpp-examples \
  zlink-dotnet-examples \
  zlink-java-examples \
  zlink-kotlin-examples \
  zlink-node-examples; do
  echo "=== ${repo} ==="
  git ls-remote --exit-code "https://github.com/zlinksystems/${repo}.git" "refs/heads/main" || exit 1
  git ls-remote --exit-code "https://github.com/zlinksystems/${repo}.git" "refs/tags/v${V}" || exit 1
done

for repo in \
  zlink-engine-server \
  zlink-unity-examples \
  zlink-unreal-examples \
  zlink-godot-examples \
  zlink-axmol-examples \
  zlink-cocos-creator-examples; do
  echo "=== ${repo} ==="
  git ls-remote --exit-code "https://github.com/zlinksystems/${repo}.git" "refs/heads/main" || exit 1
  git ls-remote --exit-code "https://github.com/zlinksystems/${repo}.git" "refs/tags/v${V}" || exit 1
done
```

- [ ] 언어 미러 저장소의 `refs/heads/main` 및 `refs/tags/v<A.B.C>` 존재(종료 코드 0)와 반환된 SHA 일치 확인
- [ ] 게임 엔진 미러 저장소의 `refs/heads/main` 및 `refs/tags/v<A.B.C>` 존재(종료 코드 0)와 반환된 SHA 일치 확인

### 5.6 템플릿 e2e 확인

`framework-templates.yml -f source=public`은 각 템플릿의 `TEMPLATE_VERSIONS`에 적힌 공개 버전을 사용한다. 게시 직후에는 아직 이전 버전을 가리키고 있으므로 [장르 템플릿의 고정 버전](../../scripts/local-package/README.ko.md#장르-템플릿의-고정-버전) 절차에 따라 고정 버전을 먼저 갱신한다.

- [ ] **템플릿 고정 버전(`TEMPLATE_VERSIONS`) 갱신 및 `main` 병합**:
  - `framework/languages/{cpp,dotnet,java,node}/templates/TEMPLATE_VERSIONS` (`java` 파일은 Java·Kotlin 공용) 및 `framework/templates/connector-examples/TEMPLATE_VERSIONS`에서 `ZLINK_TEMPLATE_FRAMEWORK_VERSION`(binding을 고정하는 `dotnet`·`java`·`node`·`connector-examples`는 `ZLINK_TEMPLATE_BINDING_VERSION`, `dotnet`은 필요 시 `ZLINK_TEMPLATE_NETWORK_SYNC_VERSION`·`ZLINK_TEMPLATE_NETWORK_SYNC_BINDING_VERSION`)을 새 공개 버전으로 수정한다. `ZLINK_TEMPLATE_LOCATION_SERVER_VERSION`은 직접 수정하지 않고 `framework/location-server/VERSION`이 소유한다.
  - 동기화 및 검증 실행 후 PR을 열어 `main`에 병합한다.
    ```bash
    scripts/local-package/build-wsl.sh --sync-versions
    scripts/local-package/build-wsl.sh --verify-versions
    git fetch --tags
    python3 scripts/templates/check-template-bindings.py
    ```
- [ ] **공개 패키지 기준 템플릿 e2e 실행**:
  ```bash
  gh workflow run framework-templates.yml --ref main -f source=public
  ```
- [ ] 템플릿이 새로 게시된 패키지로 빌드되고 Docker e2e 통과 확인

---

## 6. 후속 작업

- [ ] **Node 소비자 lockfile 재생성 및 `main` PR 병합**:
  `scripts/local-package/sync-version.py`의 `FRAMEWORK_RELEASE_NODE_LOCKS`에 등록된 다음 디렉터리에서 lockfile을 재생성한다.
  ```bash
  for dir in \
    framework/languages/node/perf \
    framework/languages/node/tutorial \
    framework/languages/node/tutorial/StreamClient \
    framework/languages/node/tutorial/HttpClient \
    framework/languages/node/quickstart; do
    (cd "$dir" && npm install --package-lock-only)
  done
  python3 scripts/local-package/sync-version.py --check --check-node-locks
  ```
  검증 통과 후 PR을 열어 `main`에 병합한다.
- [ ] **출시 가지 수정 역병합**: `release/*` 가지에서 수정한 커밋·문서가 있으면 게시 당일 `main` PR로 제출한다.
- [ ] **공개 문서 사이트 배포 (`docs.yml`)**:
  `.github/workflows/docs.yml`은 입력 없는 `workflow_dispatch` 전용이며 `Upload artifact`와 `deploy` job에 `github.ref == 'refs/heads/main'` 조건이 걸려 있으므로, 릴리스 노트·역병합 문서가 `main`에 반영된 뒤 반드시 `--ref main`으로 실행한다.
  ```bash
  gh workflow run docs.yml --ref main
  gh run list --workflow=docs.yml --limit 3
  gh run watch <run_id>
  ```
  - `deploy` job이 `success`인지 확인하고, 공개 사이트(`https://docs.zlink.systems/`)에 새 버전 문서·릴리스 노트가 반영되었는지 확인한다.
- [ ] **Upstream 패키지 PR 확인**: `microsoft/vcpkg` 및 `conan-io/conan-center-index`에 갱신 PR을 제출해야 하는지 확인한다([PR 초안](./pr-drafts/)).

---

## 7. 관련 문서

- [빌드·배포 파이프라인 한눈에 보기](./release-pipeline.ko.md)
- [패키징 절차](./packaging.ko.md)
- [버전 정책](./versioning.ko.md)
- [릴리스 노트](./release-notes/)
