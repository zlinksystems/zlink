[English](./release-checklist.md) | [한국어](./release-checklist.ko.md)

# Framework Release Checklist

This document is the step-by-step execution checklist for releasing the C++, .NET, Java/Kotlin, and Node Frameworks: prerequisite checks, non-publishing verification, single-tag pushes per language, post-release verification, and follow-up work. The [build and release pipeline](./release-pipeline.md) owns workflow structure and channel authentication; the [versioning policy](./versioning.md) owns version rules.

Replace the following variables with the target versions before running the commands below.

```bash
V=<A.B.C>          # Framework release version (e.g. 0.37.0)
CORE_V=<X.Y.Z>     # Core release version (e.g. 1.34.4)
BINDING_V=<X.Y.N>  # Binding release version (e.g. 1.34.4)
```

---

## 1. Prohibitions

Do not do any of the following during the release process:

- [ ] **Push more than 3 tags at once**: GitHub does not emit workflow events when a single push contains more than 3 tags. The tags are still created, so the push looks successful unless you check `gh run list`. Push one tag per language and confirm that a workflow run starts after each push.
- [ ] **Push the common tag `framework/v<A.B.C>`**: the C++ examples (`bootstrap.cmake`) and install guide download archives only from the `framework-cpp/v<A.B.C>` GitHub Release.
- [ ] **Manually dispatch `release-dotnet.yml` before bumping the target version**: do not run `workflow_dispatch` until `framework/languages/dotnet/VERSION` matches the target version.
- [ ] **Run `publish_registry=true` or push release tags before release approval**: use only non-publishing runs (`publish_registry=false` or the daily `schedule`) during pre-release verification.
- [ ] **Publish or sign locally**: `npm publish`, `dotnet nuget push`, Maven Central uploads, and GPG signing run only in GitHub Actions workflows. The only exception is manually publishing the first version of a new npm package that does not exist yet on npm.
- [ ] **Use `registry-url` with `setup-node`**: it writes an empty `_authToken`, causing npm OIDC Trusted Publishing to fail with HTTP 404.
- [ ] **Publish with a single `cpp_platform`**: `framework-release.yml` rejects `publish_registry=true` with a single `cpp_platform`.
- [ ] **Treat a run as complete before `release-result` succeeds**: `Judge the release result` (`release-result`) must report `success`. A failed, cancelled, or skipped required job means the run is incomplete.
- [ ] **Print secret values**: never write secret values (`MAVEN_CENTRAL_*`, `SIGNING_*`, `EXAMPLES_MIRROR_KEY_*`, `ZLINK_RUNNER_STATUS_TOKEN`) to documents, logs, or reports.

---

## 2. Prerequisites

### 2.1 Core, binding, and Location server prerequisites

The release order for every language is always **Core → that binding → that framework**.

- [ ] **Check earlier release branches for unported fixes**:
  ```bash
  git fetch origin
  git cherry -v origin/main origin/release/<previous_release_branch>
  ```
  Lines starting with `+` identify commits whose patch is not present in `main`. Version commits and conflict-resolved ports appear there too, so inspect each line to confirm its change is in `main`.
- [ ] **Verify Core GitHub Release assets**:
  ```bash
  gh release view "core/v${CORE_V}" --json assets -q '.assets[].name'
  ```
  Confirm archives for the four supported platforms (`linux-x64`, `linux-arm64`, `macos-arm64`, `windows-x64`), the source tarball, `checksums.txt`, and `release-provenance.txt`.
- [ ] **Verify binding packages on registries and GitHub Releases**:
  ```bash
  curl -sI "https://registry.npmjs.org/@zlink-systems/zlink/-/zlink-${BINDING_V}.tgz" | head -1
  curl -sI "https://api.nuget.org/v3-flatcontainer/zlink/${BINDING_V}/zlink.${BINDING_V}.nupkg" | head -1
  curl -sI "https://repo1.maven.org/maven2/systems/zlink/zlink/${BINDING_V}/zlink-${BINDING_V}.pom" | head -1
  gh release view "cpp/v${BINDING_V}" --json assets -q '.assets[].name'
  ```
  Confirm every registry response returns HTTP `200`.
- [ ] **Check Node consumer lockfiles from the previous release**:
  ```bash
  python3 scripts/local-package/sync-version.py --check --check-node-locks
  ```
  The default `--check` omits this check, so run it separately.
- [ ] **Verify the Location server image is public**:
  ```bash
  bash scripts/location-server/image-digest.sh "$(cat framework/languages/java/location-server-image.txt)"
  ```
  The Location server version is managed separately via `framework/location-server/VERSION` and can differ from `framework/languages/java/VERSION`, so read the actual pin from `location-server-image.txt` instead of `${V}`. If the server changed or the image is not published, run `location-server-release.yml` before releasing the Framework. For the first publish of the package, an organization owner makes it public in package settings and reruns the failed `check-public` job.
  ```bash
  gh workflow run location-server-release.yml --ref <release_branch> -f publish_registry=true
  ```

### 2.2 Versions, manifests, and release notes

- [ ] **Update Framework `VERSION` files for all four languages**:
  - `framework/languages/cpp/VERSION`
  - `framework/languages/dotnet/VERSION`
  - `framework/languages/java/VERSION`
  - `framework/languages/node/VERSION`
- [ ] **Run and verify version synchronization**:
  ```bash
  python3 scripts/local-package/sync-version.py --write
  python3 scripts/local-package/sync-version.py --check
  ```
  Confirm the following manifests and pins match the target versions:
  - `framework/languages/cpp/vcpkg.json` (`version-string`)
  - `framework/languages/node/packages/*/package.json` (`version` and `@zlink-systems/zlink` pin)
  - `framework/languages/unity/com.zlink.stream-connector.webgl/package.json` (`version`)
  - `plugins/network-sync/connector/unity/com.zlink.network-sync/package.json` (`version`)
  - `framework/languages/java/gradle/libs.versions.toml` (`zlinkBindings`)
  - `framework/languages/cpp/CMakeLists.txt` (`ZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION`, `ZLINK_FRAMEWORK_CPP_ZLINK_CORE_VERSION`)
  - `framework/languages/cpp/packaging/conan/conanfile.py` (`zlink-cpp` version)
- [ ] **Create Korean and English release notes** under `doc/building/release-notes/`:
  - `framework-cpp-<A.B.C>.ko.md`, `framework-cpp-<A.B.C>.md`
  - `framework-dotnet-<A.B.C>.ko.md`, `framework-dotnet-<A.B.C>.md`
  - `framework-java-<A.B.C>.ko.md`, `framework-java-<A.B.C>.md`
  - `framework-node-<A.B.C>.ko.md`, `framework-node-<A.B.C>.md`
- [ ] **Build the Framework Node browser bundle** (required before local `release-check.sh`):
  ```bash
  bash scripts/local-package/build-wsl.sh node
  bash scripts/local-package/http-client/build-wsl.sh node
  (cd framework/languages/node && npm ci && node scripts/esbuild-bundle.mjs \
    packages/stream-connector/src/index.ts \
    --bundle --format=iife --global-name=ZlinkStreamConnectorBundle \
    --platform=browser --target=es2019 --supported:bigint=true \
    --outfile=packages/stream-connector/dist/browser/index.global.js)
  ```
- [ ] **Commit Framework C++ recipes before tagging** (after committing the version bump):
  ```bash
  bash scripts/dev/release-check.sh --write framework cpp "${V}"
  ```
  Commit the files updated with hashes of `zlink-framework-cpp-<A.B.C>.tar.gz` generated by `framework/languages/cpp/scripts/package-source.py`. Keep only the current release entry in `conandata.yml`.
  - `vcpkg/ports/zlink-framework/vcpkg.json`
  - `vcpkg/ports/zlink-framework/portfile.cmake`
  - `framework/languages/cpp/packaging/conan/conandata.yml`
  - `framework/languages/cpp/packaging/conan/conanfile.py`
- [ ] **Pass `release-check.sh` for all four languages**:
  ```bash
  bash scripts/dev/release-check.sh framework cpp "${V}"
  bash scripts/dev/release-check.sh framework dotnet "${V}"
  bash scripts/dev/release-check.sh framework java "${V}"
  bash scripts/dev/release-check.sh framework node "${V}"
  ```
  - `framework/node` must pass `check_unity_webgl_package`.
  - `framework/cpp` should be verified after committing the updated recipes.
- [ ] **Verify npm Trusted Publishing prerequisites**:
  Confirm every package listed in `NODE_PACKAGES` in `framework-release.yml` returns HTTP `200` on npm and has `framework-release.yml` registered as a Trusted Publisher. For a new package, publish the first version manually and complete a Trusted Publishing release within 2 days so the registration does not expire (this is an npm registry policy caution, not a check enforced by the local workflow; see [pipeline §4](./release-pipeline.md#4-how-each-channel-works)).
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
- [ ] **Check write deploy keys for all examples mirror repositories (non-publishing)**:
  ```bash
  gh workflow run examples-mirror.yml -f check_only=true
  ```
  `examples-mirror.yml` accepts only `ref` and `check_only` on `workflow_dispatch`. Confirm `git push --dry-run` succeeds for every language and game engine mirror. A dry run does not detect pushes blocked by branch protection rules.
- [ ] **Complete the pre-release audit**: confirm zero findings under root `AGENTS.md` §3 (duplicate decision owners, Execution gate bypasses, and reimplemented Core/binding decisions).

---

## 3. Non-publishing Verification and Fixes

Both `framework-release.yml` and `release-dotnet.yml` run daily non-publishing builds on `main` via `cron: '0 18 * * *'` (03:00 KST). Non-publishing runs build the binding from the current commit directly.

- [ ] **Inspect scheduled runs**:
  ```bash
  gh run list --workflow=framework-release.yml --limit 5
  gh run list --workflow=release-dotnet.yml --limit 5
  ```
- [ ] **Run manual non-publishing verification when needed** (`publish_registry=false` on the target release ref):
  ```bash
  RELEASE_REF=<release_ref>   # e.g. main or release/0.37.0
  gh workflow run framework-release.yml --ref "${RELEASE_REF}" -f target=all -f publish_registry=false -f cpp_platform=all
  # Run only after framework/languages/dotnet/VERSION matches the target version
  gh workflow run release-dotnet.yml --ref "${RELEASE_REF}" -f target=framework -f version="${V}" -f publish_registry=false
  ```
- [ ] **Required jobs to verify**:
  - `framework-release.yml`: `resolve`, `build-node-native`, `test-node`, `build-node`, `check-node-native`, `examples-node`, `test-java`, `build-java-udp-issuer`, `build-java`, `check-java-native`, `examples-java`, `test-cpp`, `source-scan-cpp`, `source-cpp`, `prebuilt-cpp`, `examples-cpp`, `packages-cpp`, `release-result`
  - `release-dotnet.yml`: `test-dotnet`, `build-framework-dotnet-windows-binding`, `build-framework-dotnet`, `examples-dotnet`, `release-result`
- [ ] **Fix failures together**:
  - Collect all failing job causes from the first failing run's logs.
  - Reproduce, fix, and verify locally, then merge the fixes to `main` in a single PR.
  - If a fix affects the spec or another language, verify parity across all four languages.
  - If C++ source files changed, rerun `bash scripts/dev/release-check.sh --write framework cpp "${V}"` and commit the updated recipe hashes.
- [ ] **Verify final non-publishing runs**:
  ```bash
  gh run view <run_id> --json headSha,conclusion,jobs \
    -q '{headSha: .headSha, conclusion: .conclusion, failed: [.jobs[] | select(.conclusion != "success" and .conclusion != "skipped") | {name, conclusion}]}'
  ```
  Confirm `headSha` matches `RELEASE_SHA` and `Judge the release result` (`release-result`) reports `success` in both workflows.
- [ ] **Obtain release approval**: record the final non-publishing results, target commit SHA (`RELEASE_SHA`), registry pre-checks, and any remaining issues, then obtain approval before creating or pushing tags.

---

## 4. Publishing Procedure (One Tag per Language)

Once `RELEASE_SHA` is finalized and approved, create and push one tag at a time. Wait until `release-result` reports `success` before pushing the next language's tag. Release C++ with a tag because `wait-tutorial-cpp`, `tutorial-cpp`, and `mirror-cpp` run only on tag pushes.

> In `examples-mirror.yml`, the `unity` mirror updates only when both the `dotnet` and `node` tags exist. Releasing `.NET` before `Node` updates `unity` when the `Node` release finishes.

### 4.1 .NET (`framework-dotnet/v<A.B.C>`)

- [ ] Create and push the single tag:
  ```bash
  git tag "framework-dotnet/v${V}" <RELEASE_SHA>
  git push origin "framework-dotnet/v${V}"
  ```
- [ ] Confirm the run started and monitor it:
  ```bash
  gh run list --workflow=release-dotnet.yml --limit 3
  gh run watch <run_id>
  ```
- [ ] Expected path: `check-mirror-access`, `test-dotnet`, `build-framework-dotnet-windows-binding`, `build-framework-dotnet`, `examples-dotnet` → after `publish-framework-dotnet`, the following two branches run in **parallel** and are both checked by `release-result`:
  - Branch 1 (tag push only): `release-network-sync-unity`
  - Branch 2: `wait-tutorial-dotnet` (every 30s, up to 30 min) → `tutorial-dotnet` → `mirror-dotnet`
  - Because the tutorial and mirror can succeed even if Unity attachment fails, confirm both branches report `success` in `release-result`.
- [ ] Confirm `release-result` reports `success`. (`.snupkg` upload retries up to 15 times at 60s intervals and warns without failing the release.)

### 4.2 Node (`framework-node/v<A.B.C>`)

- [ ] Create and push the single tag:
  ```bash
  git tag "framework-node/v${V}" <RELEASE_SHA>
  git push origin "framework-node/v${V}"
  ```
- [ ] Confirm the run started and monitor it:
  ```bash
  gh run list --workflow=framework-release.yml --limit 3
  gh run watch <run_id>
  ```
- [ ] Expected path: `resolve` (includes npm package existence check) → `check-mirror-access`, `build-node-native`, `test-node`, `build-node`, `check-node-native`, `examples-node` → `publish-node`; after `publish-node`, the following two branches run in **parallel** and are both checked by `release-result`:
  - Branch 1 (tag push only): `release-unity` (attaches `com.zlink.stream-connector.webgl-*.tgz`)
  - Branch 2: `wait-tutorial-node` (npm every 30s up to 45 min, then engine-server NuGet every 30s up to 30 min) → `tutorial-node` → `mirror-node`
  - Because the tutorial and mirror can succeed even if Unity attachment fails, confirm both branches report `success` in `release-result`.
- [ ] Confirm `release-result` reports `success`.

### 4.3 Java and Kotlin (`framework-java/v<A.B.C>`)

- [ ] Create and push the single tag:
  ```bash
  git tag "framework-java/v${V}" <RELEASE_SHA>
  git push origin "framework-java/v${V}"
  ```
- [ ] Confirm the run started and monitor it:
  ```bash
  gh run list --workflow=framework-release.yml --limit 3
  gh run watch <run_id>
  ```
- [ ] Expected path: `resolve` (includes Location server image public check) → `check-mirror-access`, `test-java`, `build-java-udp-issuer`, `build-java`, `check-java-native`, `examples-java` → `publish-java` → `wait-tutorial-java` (every 30s, up to 30 min) → `tutorial-java` → `mirror-java`, `mirror-kotlin` → `release-result`
- [ ] Confirm `release-result` reports `success`.

### 4.4 C++ (`framework-cpp/v<A.B.C>`)

- [ ] Create and push the single tag:
  ```bash
  git tag "framework-cpp/v${V}" <RELEASE_SHA>
  git push origin "framework-cpp/v${V}"
  ```
- [ ] Confirm the run started and monitor it:
  ```bash
  gh run list --workflow=framework-release.yml --limit 3
  gh run watch <run_id>
  ```
- [ ] Expected path: `resolve` → `check-mirror-access`, `test-cpp`, `source-scan-cpp`, `source-cpp`, `prebuilt-cpp` (four supported platforms), `examples-cpp`, `packages-cpp` (`cpp-packages-check.yml`, creates `cpp-recipes` artifact) → `publish-cpp` → `wait-tutorial-cpp` (GitHub Release `linux-x64` prebuilt, every 30s up to 30 min) → `tutorial-cpp` → `mirror-cpp` → `release-result`
- [ ] Confirm `release-result` reports `success`.

### 4.5 Rerunning after a partial failure

- `.NET` nuget.org and `Node` npm skip versions that already exist. Re-dispatching the same version with `publish_registry=true` publishes only missing packages. However, a `publish_registry=true` dispatch skips the tag-push-only Unity UPM attachment jobs (`release-network-sync-unity`, `release-unity`); if Unity UPM attachment failed, rerun the failed job in that existing **tag push run** instead.
- `C++` GitHub Release uploads use `overwrite_files: true`, so rerunning the failed job replaces matching files.
- `Java` Maven Central uploads every `artifact_ids` entry in one bundle; fix the failure cause before rerunning.

---

## 5. Post-release Verification

### 5.1 .NET (nuget.org and GitHub Release)

Read the package list from `DOTNET_PACKAGES` and the extra `dotnet pack` projects inside the `build-framework-dotnet` job in `.github/workflows/release-dotnet.yml`, resolving each `.csproj` `<PackageId>` (falling back to the project filename) in lowercase.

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

- [ ] Confirm HTTP `200` for every NuGet package above
- [ ] Confirm `com.zlink.network-sync-<A.B.C>.tgz` is attached to GitHub Release `framework-dotnet/v<A.B.C>`

### 5.2 Node (npm and GitHub Release)

Read the package list from `NODE_PACKAGES` in `.github/workflows/framework-release.yml`.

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

- [ ] Confirm HTTP `200` for every npm tarball above
- [ ] Confirm `com.zlink.stream-connector.webgl-<A.B.C>.tgz` is attached to GitHub Release `framework-node/v<A.B.C>`

### 5.3 Java and Kotlin (Maven Central)

Read `artifact_ids` from `framework/languages/java/scripts/upload-central-bundle.sh`, which is invoked by the `publish-java` job in `.github/workflows/framework-release.yml`.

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

- [ ] Confirm HTTP `200` for every Maven Central POM above

### 5.4 C++ (GitHub Release assets and SHA256 checksums)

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

- [ ] Confirm `zlink-framework-cpp-<A.B.C>.tar.gz` and `.sha256` exist and pass checksum verification
- [ ] Confirm prebuilt `.tar.gz` and `.sha256` exist and pass checksum verification for all four supported platforms
- [ ] Confirm `zlink-framework-cpp-<A.B.C>-recipes.tar.gz` is attached

### 5.5 Examples mirrors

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

- [ ] Confirm every language mirror has `refs/heads/main` and `refs/tags/v<A.B.C>` (exit code 0) and matching returned SHAs
- [ ] Confirm every game engine mirror has `refs/heads/main` and `refs/tags/v<A.B.C>` (exit code 0) and matching returned SHAs

### 5.6 Template e2e verification

`framework-templates.yml -f source=public` uses the published versions pinned in each template's `TEMPLATE_VERSIONS`. Right after publishing, those files still point to the previous versions, so update the pins first following [Genre template pins](../../scripts/local-package/README.md#genre-template-pins).

- [ ] **Update template pins (`TEMPLATE_VERSIONS`) and merge to `main`**:
  - Update `ZLINK_TEMPLATE_FRAMEWORK_VERSION` in `framework/languages/{cpp,dotnet,java,node}/templates/TEMPLATE_VERSIONS` (the `java` file owns both Java and Kotlin templates) and `framework/templates/connector-examples/TEMPLATE_VERSIONS`. Also update `ZLINK_TEMPLATE_BINDING_VERSION` where pinned (`dotnet`, `java`, `node`, `connector-examples`), and `ZLINK_TEMPLATE_NETWORK_SYNC_VERSION` / `ZLINK_TEMPLATE_NETWORK_SYNC_BINDING_VERSION` in `dotnet` when applicable. Do not edit `ZLINK_TEMPLATE_LOCATION_SERVER_VERSION` here; `framework/location-server/VERSION` owns it.
  - Run sync and verification, then open a PR and merge it into `main`:
    ```bash
    scripts/local-package/build-wsl.sh --sync-versions
    scripts/local-package/build-wsl.sh --verify-versions
    git fetch --tags
    python3 scripts/templates/check-template-bindings.py
    ```
- [ ] **Run template e2e against the published packages**:
  ```bash
  gh workflow run framework-templates.yml --ref main -f source=public
  ```
- [ ] Confirm templates build with the newly published packages and pass Docker e2e

---

## 6. Follow-up Tasks

- [ ] **Regenerate Node consumer lockfiles and merge a PR into `main`**:
  Regenerate lockfiles in the directories listed in `FRAMEWORK_RELEASE_NODE_LOCKS` in `scripts/local-package/sync-version.py`.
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
  After the check passes, open a PR and merge it into `main`.
- [ ] **Port release-branch fixes back to `main`**: open a PR to `main` on the release day for any code or documentation changed on `release/*`.
- [ ] **Deploy the public documentation site (`docs.yml`)**:
  `.github/workflows/docs.yml` is `workflow_dispatch`-only with no inputs, and both `Upload artifact` and the `deploy` job require `github.ref == 'refs/heads/main'`. Once release notes and backported doc updates are merged to `main`, run it with `--ref main`:
  ```bash
  gh workflow run docs.yml --ref main
  gh run list --workflow=docs.yml --limit 3
  gh run watch <run_id>
  ```
  - Confirm the `deploy` job reports `success` and that `https://docs.zlink.systems/` serves the new version's docs and release notes.
- [ ] **Check upstream package PRs**: confirm whether `microsoft/vcpkg` and `conan-io/conan-center-index` require update PRs ([PR drafts](./pr-drafts/)).

---

## 7. Related Documents

- [Build and release pipeline at a glance](./release-pipeline.md)
- [Packaging procedure](./packaging.md)
- [Versioning policy](./versioning.md)
- [Release notes](./release-notes/)
