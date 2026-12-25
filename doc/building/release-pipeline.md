[English](./release-pipeline.md) | [한국어](./release-pipeline.ko.md)

# Build and Release Pipeline at a Glance

This page summarizes **where** (GitHub Actions workflow), **how** (trigger and authentication), and
**to where** (public channel) each zlink component is built and released. Procedures live in the
[packaging guide](./packaging.md); accounts and secrets in internal document (`zlink/ops/release-accounts.md` in the private repository zlinksystems/docs).
Every release runs in GitHub Actions; nothing is published from a local machine, except the first version of a new npm package ([section 4](#4-how-each-channel-works)).

## 1. Release path per component

| Component | Artifact | Channel | Workflow | Trigger | Auth |
| --- | --- | --- | --- | --- | --- |
| Core (`core/`) | native archives for the four supported platforms (`.tar.gz` and `.zip` each), source tarball, checksums, provenance | GitHub Release `core/vX.Y.Z` | `build.yml` | create the `core/vX.Y.Z` tag, then `workflow_dispatch` on that ref | `GITHUB_TOKEN` |
| Core (Conan) | recipe | ConanCenter | none (PR) | PR to `conan-io/conan-center-index` `recipes/zlink/` | GitHub account |
| Core (vcpkg) | port | microsoft/vcpkg | none (PR) | PR to `microsoft/vcpkg` `ports/zlink/` + `versions/` | GitHub account |
| Binding C++ | source archive (all of `bindings/cpp` plus the root LICENSE; the vcpkg port and the Conan recipe build it against the installed Core package) | GitHub Release `cpp/vX.Y.Z` | `bindings-release.yml` | `cpp/v*` tag or `create_release=true` dispatch | `GITHUB_TOKEN` |
| Binding Node | `@zlink-systems/zlink` (with prebuilds for the four supported platforms) | npm | `bindings-release.yml` | `node/v*` tag or `publish_registry=true` dispatch | npm Trusted Publishing (OIDC, provenance) |
| Binding Java | `systems.zlink:zlink` (with Core for the four supported platforms), `zlink-ext-netty` | Maven Central, GitHub Packages | `bindings-release.yml` | `java/v*` tag or `publish_registry=true` dispatch | `MAVEN_CENTRAL_*`, `SIGNING_*` (GPG) |
| Binding .NET | `Zlink` nupkg (+snupkg) | nuget.org | `release-dotnet.yml` (target `binding`) | `dotnet/v*` tag or `publish_registry=true` dispatch | nuget Trusted Publishing (`NuGet/login`, policy `zlink-dotnet-release`) |
| Framework C++ | source archive + sha256 (`framework/languages/cpp/scripts/package-source.py`: `framework/languages/cpp` without `packaging/` + `framework/runtime` + `framework/LICENSE`, byte-for-byte reproducible from the commit, generated protocol headers verified with `--check`, hashes must equal the tag's recipe values), plus shared prebuilt archives + sha256 for the four supported platforms (Framework shared libraries, headers, and CMake config with that platform's Core prebuilt and C++ binding); all assets are built from the single resolved release ref (`framework-cpp/v*` for a tag run, `framework-cpp/vA.B.C` for a publishing dispatch), and one job uploads them to the GitHub Release after every one is built. A dispatch that does not publish takes the dispatched commit and leaves the Release alone; [§4](#4-how-each-channel-works) lists the checks before a publication | GitHub Release at the resolved release ref | `framework-release.yml`; runner and compiler matrix in `framework/languages/cpp/packaging/prebuilt-platforms.json` | `framework-cpp/v*` tag, or `target=cpp`, `publish_registry=true` dispatch | `GITHUB_TOKEN` |
| Framework Node | `@zlink-systems/*` packages | npm | `framework-release.yml` | `framework-node/v*` tag, or `target=node`, `publish_registry=true` dispatch | npm Trusted Publishing (registered per package) |
| Framework JVM | `systems.zlink:zlink-framework-*` artifacts (incl. Kotlin) | Maven Central | `framework-release.yml` | `framework-java/v*` tag, or `target=java`, `publish_registry=true` dispatch | `MAVEN_CENTRAL_*`, `SIGNING_*` |
| Framework .NET | `Zlink.Framework*`, `Zlink.HttpClient`, `Zlink.Stream.Connector`, etc. | nuget.org | `release-dotnet.yml` (target `framework`) | `framework-dotnet/v*` tag, or `publish_registry=true` dispatch | nuget Trusted Publishing |
| Location server | image `ghcr.io/zlinksystems/zlink-location:A.B.C` (linux/amd64, linux/arm64) | GitHub Container Registry | `location-server-release.yml` | `publish_registry=true` dispatch | `GITHUB_TOKEN` |
| Documentation site | mkdocs static site | GitHub Pages | `docs.yml` | dispatch | `GITHUB_TOKEN` |
| Examples mirrors | the tree `scripts/tutorial/export_examples.py` exports from `framework/languages/<lang>/{quickstart,tutorial,samples}` | eleven read-only repositories: `zlinksystems/zlink-<lang>-examples` for each of the five languages, and six for game engines; Java and Kotlin have separate exported trees but share the Java framework release; `main` = latest release plus later fixes, tags `vA.B.C` | `examples-mirror.yml` | called (`workflow_call`) by the release workflows (`framework-release.yml`, `release-dotnet.yml`) after that language's packages are published and its tutorial verified (tagged on the mirror too; a tag push itself does not run this workflow — the packages do not exist yet at that moment, #884), or a `ref` dispatch; a `main` push does not run it — between releases main's examples use unpublished APIs and the smoke fails (#997); `examples-smoke.yml` builds and runs the same tree's lane for that language without a checkout before the push | one write deploy key per mirror (`EXAMPLES_MIRROR_KEY_<LANG>`) |

Python, Go, and Rust bindings have jobs in `bindings-release.yml` but are outside the public release
scope. `core-conan-release.yml` is a legacy workflow for a private Conan remote and has no secrets.

## 2. Where the build scripts and tools live

| Target | Local entry point | Build in CI / release | Output |
| --- | --- | --- | --- |
| Core | `scripts/build-core.sh dev\|release\|release-gate` (trees `core/build-dev`, `core/build-release`). Direct CMake: [build guide](./build-guide.md), [CMake options](./cmake-options.md) | the platform jobs of `build.yml` build `core/` with CMake and archive `core/dist/<platform>/` | GitHub Release `core/vX.Y.Z` assets |
| Core local prefix | `scripts/local-package/core/fetch-release.sh --version V --platform P` (release archive → `~/.cache/zlink/core/<V>/<P>`), `scripts/gate/materialize-local-core-prefix.sh` (dev build → prefix) | every binding and framework job uses the same `fetch-release.sh` | `~/.cache/zlink/core/`; CI uses `.artifacts/core-release/` |
| Bindings (7 languages) | `scripts/local-package/build-wsl.sh [cpp\|node\|java\|dotnet\|python\|go\|rust\|c]` (Windows: `build-windows.ps1`); per-language tests `bindings/<lang>/tests/run_tests.sh` | the "Build and test" step of each `bindings-release.yml` / `release-dotnet.yml` job | `.artifacts/wsl/{npm,nuget,maven,install}/` |
| Framework C++ | presets in `framework/languages/cpp/CMakePresets.json`, Windows `build-windows.ps1` (Ninja with the Visual Studio 2022 compiler and vcpkg; without `VCPKG_ROOT`, it uses the developer shell's installation or the installation found by `vswhere`); samples `samples/<name>/run_sample.sh` | `framework-release.yml` produces the source archive and shared prebuilt archives for linux-x64, linux-arm64, macos-arm64, and windows-x64 | GitHub Release `framework-cpp/vA.B.C` |
| Framework .NET | `dotnet build framework/languages/dotnet/Zlink.Framework.sln` (needs `ZLINK_LOCAL_PACKAGE_ROOT`); samples `samples/<name>/<name>.sln` | `framework-dotnet.yml` (verification), `release-dotnet.yml` target `framework` (pack and push) | nuget.org |
| Framework JVM | `framework/languages/java/gradlew assemble` (`test` for tests); Central bundle via `scripts/upload-central-bundle.sh` | `framework-release.yml` `build-java-udp-issuer` (the UDP issuer in the `zlink-framework-core` JAR, for linux-x64, linux-arm64, macos-arm64, and windows-x64), `build-java` (build), `check-java-native` (opens a connect token with that JAR on the four platforms), `publish-java` (sign and upload) | Maven Central |
| Framework Node | `npm ci && npm run build` in `framework/languages/node`; the http-client local tarball via `scripts/local-package/http-client/build-wsl.sh node`; gate `npm run verify:ci`, release gate `verify:release` | `framework-node.yml` (verification), `framework-release.yml` `build-node` (pack), `publish-node` (publish) | npm |
| Version sync | `scripts/local-package/sync-version.py --write` or `build-wsl.sh --sync-versions` / `--verify-versions` | every release job verifies tag, `VERSION`, and manifests agree | — |
| Integrated gates | `scripts/gate/{rebuild-dev,framework-gate,bindings-gate,cross-language-e2e}.sh <tag>` ([README](../../scripts/gate/README.md)) | the CI workflows cover only part of this scope, as a platform matrix; the C++ cross-language tests (`framework/languages/cpp/cross-language/run_cross_language_smoke.sh`), the tests inside the sample projects, and .NET `SampleRegressionTests` run only in the local gates | `zlink-work/gates/<tag>/` |
| Performance | `scripts/perf/perf-ticket.sh submit …` (ticket queue, `perf-queue-runner.sh`) | never in CI | `.artifacts/perf-queue/`, `doc/perf/perf/` |
| CI helpers | `.github/actions/msvc-env` (Windows MSVC environment), `scripts/ci/dotnet-test.sh`, `scripts/ci/core-ctest.py` (the Core tests on Linux, Windows and macOS; the exclusion list is `core/tests/ci-exclusions.txt`) | called by the workflows | — |
| Workflows | `.github/workflows/`: `build.yml`, `bindings-release.yml`, `release-dotnet.yml`, `framework-release.yml`, `framework-cpp.yml`, `framework-node.yml`, `framework-dotnet.yml`, `pr-verify.yml`, `docs.yml`, (legacy) `core-conan-release.yml` | — | — |

## 3. Order

Number rules and compatibility are owned by the [versioning policy](./versioning.md). The sources of truth
are `VERSION` (Core), `bindings/<language>/VERSION`, and `framework/languages/<language>/VERSION`;
`scripts/local-package/sync-version.py --write` aligns manifests and pins with those sources. Per-language
order is always **Core → that binding → that framework**. Framework packages pin published binding packages,
so the order never inverts.

1. Core: update `VERSION`, add a `core/CHANGELOG.md` section, push `core/vX.Y.Z`, dispatch `build.yml`
   on that ref. Check the release assets, `checksums.txt`, and `release-provenance.txt`.
2. Bindings: update the target language VERSION, run `sync-version.py --write`, and push
   `<language>/vX.Y.N` (`bindings-release.yml`; .NET uses `release-dotnet.yml`). Each job verifies that
   the selected VERSION and the checkout's Core `VERSION` and sources match their tags exactly, then fetches the Core release archive
   (`scripts/local-package/core/fetch-release.sh`), then builds, tests, and packs. CI never rebuilds Core.
3. Location server: update `framework/location-server/VERSION` and run `sync-version.py --write`. The samples'
   `location-server-image.txt` and the templates' `TEMPLATE_VERSIONS` follow it. Dispatch
   `location-server-release.yml` with `publish_registry=true`. The samples and the tutorial pull this image, so
   publish it before the Framework. Skip this step when the server has not changed.
4. Framework: update the target language VERSION and push `framework-<language>/vA.B.C`.
   To release all four languages, push one tag per language; do not use the common tag `framework/vA.B.C`.
   The workflows release C++ too when they get the common tag, but the C++ examples (`bootstrap.cmake`)
   and the install guide download the archives only from the `framework-cpp/vA.B.C` GitHub Release.
   `framework-release.yml` publishes only the selected C++, Node, or JVM packages; .NET uses
   `release-dotnet.yml`. The workflow waits until the pinned binding package is served by its registry.
   When it publishes, `framework-release.yml` first checks that the Location server image of the language can be
   pulled without a login, and stops if it cannot.
   A run that publishes the Framework (a tag push, or a dispatch of `framework-release.yml` or of
   `release-dotnet.yml` with target `framework`, with `publish_registry=true`) first
   checks with `git push --dry-run` that all eleven examples repositories
   (five languages, six for game engines) are writable. If any of them is not, no publishing job starts.
   To check by hand, run `gh workflow run examples-mirror.yml -f check_only=true`. A dry run sends no
   commits and changes no ref, so it does not show a push that a branch protection rule would refuse.
   For C++, the recipes are written on the release branch before the tag (#1941). Commit the version
   bump, run `scripts/dev/release-check.sh --write framework cpp A.B.C`, commit the changed recipes,
   and tag that commit. The command builds the commit's source archive with
   `framework/languages/cpp/scripts/package-source.py` and writes the version, SHA512, and sha256 into
   `vcpkg/ports/zlink-framework` and `framework/languages/cpp/packaging/conan`. `conandata.yml` keeps
   only this release's entry. The archive is byte-for-byte reproducible from the commit and does not
   contain `packaging/`, so the recipe commit does not change the archive. `framework-release.yml`
   runs the same command again on the commit to release. When the recipes change, a publishing run fails before it
   publishes, and a run that does not publish only warns.
5. Conan and vcpkg (Core and binding C++): **after the release, the `sync-recipes` job updates
   `conandata.yml` and `portfile.cmake` with `release-check.sh --write` and pushes the
   `release-recipes/core-vX` branch**; the release bot opens that branch as a PR to `main`, because
   repository settings do not let Actions open pull requests (Issue #378, PM decision 2026-12-14).
   A person checks the values in that PR and merges it. The values are hashes of the
   release assets and can be computed only after the tag exists, so this step comes after step 4.
   The Framework C++ recipes are written before the tag in step 4.
   Opening PRs in the upstream repositories (`microsoft/vcpkg`, `conan-io/conan-center-index`) is
   still done by a person. Draft bodies are in `doc/building/pr-drafts/`.
6. Node lockfiles: after Framework Node is published, run `npm install --package-lock-only` in
   `framework/languages/node/perf` and in `tutorial`, `tutorial/StreamClient`, `tutorial/HttpClient`,
   and `quickstart` under `framework/languages/node`, and commit the lockfiles to `main`. The release bump updates only
   `package.json`; a lockfile that points to the new version can be created only after publishing (#1002).
7. Fixes made only on a release branch, documents included: open a PR to `main` on the day of the publication and merge it
   before the next release starts. A missed one makes the next version, released from `main`, undo the fix. When you start a
   release, run `git fetch origin` and then `git cherry -v origin/main origin/release/<name>` for each earlier release
   branch. A line that starts with `+` is a commit whose patch isn't in `main`. Version commits, and commits ported with a
   conflict, appear there too, so check for each line that the change is in the current `main`.

```bash
gh workflow run build.yml --ref core/v0.17.5 -f libzlink_version=0.17.5
gh workflow run bindings-release.yml -f target=node -f version=0.17.7 -f create_release=true -f publish_registry=true
gh workflow run release-dotnet.yml -f target=binding -f version=0.17.7 -f publish_registry=true
gh workflow run location-server-release.yml --ref release/0.37.0 -f publish_registry=true
gh workflow run framework-release.yml -f target=node -f version=0.11.1 -f publish_registry=true
gh workflow run release-dotnet.yml -f target=framework -f version=0.11.1 -f publish_registry=true
```

Without `publish_registry=true`, `framework-release.yml` and `release-dotnet.yml` publish nothing. For C++ such a run
still runs the full tests and, when it builds all four platforms, the examples on the files it built. A tag push always publishes. Even without publishing, the .NET, Node, and JVM Framework runs need their pinned
binding on its registry (nuget.org, npm, Maven Central) to build.

## 4. How each channel works

- **GitHub Release**: `softprops/action-gh-release` creates the per-tag release and uploads assets.
  Core release notes are extracted from the matching `core/CHANGELOG.md` section.
  Release Framework C++ with a tag: a dispatch that publishes runs neither the tutorial check that follows a publication
  (`framework-tutorial.yml`) nor the example repository upload. A publishing run always uploads all four platforms, and only after the full tests (`full` of
  `framework-cpp.yml`) and the quickstart, tutorial, and seven samples, run on the files to be uploaded (Linux x64 and Windows x64), have
  succeeded. One platform in `cpp_platform` is accepted only by a run that does not publish, and that run skips the
  examples. If a publication fails after some of the four platforms' files were uploaded, rerun only the failed job
  of the same run; it uploads the same files again.
- **npm**: published with OIDC, no token (`npm publish --provenance --access public`). Every package
  needs a Trusted Publisher on npmjs.com (GitHub org `zlinksystems`, repo `zlink`, workflow filename):
  the binding uses `bindings-release.yml`, and the framework uses `framework-release.yml`.
  For the framework, `publish-node` publishes the tarballs that `build-node` packed, unchanged.
  For the binding, `verify-node-package` installs the tarball that `release-node` packed on the four platforms
  and exchanges one request, and then `publish-node` publishes it unchanged. If one platform fails, nothing is published.
  Trusted Publishing works only for a package that npm already has. Before a release with a new package,
  publish its first version by hand with the npm account and add its Trusted Publisher. A new Trusted
  Publisher expires, and has to be added again, unless a publish that uses it succeeds within 2 days
  ([npm docs](https://docs.npmjs.com/trusted-publishers)). When `framework-release.yml` publishes Node, it
  first checks that npm has every package name; if one is missing, or npm cannot be asked, that run publishes
  no language.
  `setup-node`'s `registry-url` is not used (it writes an empty `_authToken` and causes 404s).
- **Maven Central**: `*/scripts/upload-central-bundle.sh` uploads a bundle with sources, javadoc, and
  signatures to the Central Portal Publisher API with `publishingType=AUTOMATIC`. For the binding, Gradle
  signs (in-memory GPG). For the framework, `build-java` builds without signing, and in `publish-java` the
  script signs with `gpg` and makes the bundle. For the binding, `verify-java-package` exchanges one request in an
  empty folder on each of the four platforms with the JAR that `release-java` built, and then `publish-java` publishes
  that JAR without building it again. If one platform fails, nothing is published. The bundle goes public
  without a click once validation passes. Poll
  `POST https://central.sonatype.com/api/v1/publisher/status?id=<deployment>`.
  For the framework, `check-java-native` opens a connect token with the built `zlink-framework-core` JAR on the
  four platforms before `publish-java`. If one platform fails, nothing is published.
- **nuget.org**: pushed with the short-lived token from `NuGet/login@v1`. Policy
  `zlink-dotnet-release` is bound to the workflow filename `release-dotnet.yml`, so no other workflow
  can push. Package IDs are `Zlink` and `Zlink.*` (`Systems.` is reserved on nuget.org). The snupkg is
  accepted only after package validation, so it is retried up to 30 times for the binding and 15 times for the Framework, and never fails the release.
- **ghcr.io (Location server)**: `location-server-release.yml` pushes the two images it tested and, last, makes the
  version tag point to both. A run that fails half way leaves no version tag, so re-run its failed jobs. It pushes
  nothing for a version that already exists. The digest is in the run's summary. Without `publish_registry` the
  workflow only builds and tests.
  If the registry does not answer that the version is missing, the run stops without writing the version tag.
  The first push of the package is private. The organization owner makes it public in the package settings, and the
  failed `check-public` job is run again.
- **ConanCenter and vcpkg**: recipes only, no binaries. Consumers download the source tarball from the
  GitHub Release, verify the hash, and build locally. Upstream maintainers merge the PRs.

## 5. Registry propagation and retries

Right after a publish, registries show metadata before serving the file (npm tarball about 3 minutes,
nuget flat container after validation). The framework workflows and framework CI wait for the pinned
binding tarball/nupkg to return 200, once a minute for up to 45 minutes. nuget.org and the
Framework's npm publishing skip versions that already exist, so re-dispatching the same version with
`publish_registry=true` after a partial failure publishes only what is missing. Maven Central gets every
artifact in one bundle, and only the files of the C++ GitHub Release that are uploaded again are replaced.

## 6. Post-release checks

```bash
curl -sI https://registry.npmjs.org/@zlink-systems/zlink/-/zlink-0.17.5.tgz | head -1
curl -sI https://api.nuget.org/v3-flatcontainer/zlink/0.17.5/zlink.0.17.5.nupkg | head -1
curl -sI https://repo1.maven.org/maven2/systems/zlink/zlink/0.17.5/zlink-0.17.5.pom | head -1
gh release view core/v0.17.5 --json assets -q '.assets[].name'
```

A run of `framework-release.yml` or `release-dotnet.yml` is finished only when its last job, `Judge the
release result` (`release-result`), succeeds. That job checks that every job needed for the selected target
and the kind of run (publishing, tag push) succeeded. It fails when a needed job was skipped, or when any job
failed or was cancelled. The table of needed jobs is only in `scripts/ci/release-result.py`.

After publishing the Framework, confirm that every language's templates build against the
published packages and pass their e2e. Template checks before a publish use packages
built from the commit (`source=local`), so this step is the only check that main's templates,
which follow the next release's API, match the published packages ([#5308](https://github.com/zlink-systems/zlink/issues/5308)).

```bash
gh workflow run framework-templates.yml --ref main -f source=public
```

## 7. Supported platforms and runtime requirements

| Platform | Core release | Framework C++ prebuilt | Node prebuild | .NET runtimes | Notes |
| --- | --- | --- | --- | --- | --- |
| linux-x64 | ✅ | ✅ | ✅ | ✅ | ubuntu-24.04, GCC 13; needs glibc ≥ 2.38 |
| linux-arm64 | ✅ | ✅ | ✅ | ✅ | ubuntu-24.04-arm, GCC 13; needs glibc ≥ 2.38 |
| macos-arm64 | ✅ | ✅ | ✅ | ✅ | macos-15 (arm64), Xcode 16.4 / Apple Clang. Core is also built and tested on this runner. The Framework C++ prebuilt requires a Core release whose macOS archive is relocatable (Core ≥ 1.3) |
| windows-x64 | ✅ | ✅ | ✅ | ✅ | windows-2022, MSVC; the Core archive bundles the OpenSSL DLLs |
| windows-arm64 | ❌ | ❌ | ❌ | ❌ | unsupported (decided 2026-09-14) |
| macos-x64 (Intel) | ❌ | ❌ | ❌ | ❌ | unsupported from Core up (decided 2026-09-09) |

The macos-arm64 prebuilt requires Xcode 16.4 / Apple Clang. The installed `zlink::framework` CMake
target propagates `-fexperimental-library` to both consumer compile and link lines because its public
headers use `std::stop_token`. A non-CMake consumer must add `-fexperimental-library` to both its
compile and link commands.

The Conan pin fixes recipe revisions in the committed lockfile and package IDs in the platform file;
binaries built from source on the runner are not byte-identical between runs.

## 8. CI (verification) workflows

Verification runs separately from releases. **All but two run only on request (`workflow_dispatch`)**; release workflows also call some of them.
No verification starts from a schedule. `pr-verify.yml` runs on request and on a push to main.
`framework-cpp-terminators.yml` runs on a PR to main that changes anything listed in its `paths`, such as the C++ public headers or the terminator inventory. Start one with `gh workflow run <file> --ref <branch>`. A person decides to merge after reviewing the results; there is no merge queue or automatic merge. Framework CI
uses only the published binding packages and Core release archives (the C++ tests and the Java tests of PR Verify build
and use the Core and bindings of the checkout), and includes only the `cross-language` e2e. The seven
samples (Bingo, DeliveryDispatch, GameQuest, ShoppingMall, SupportChat, TicTacToe, ZoneWorld) are
not run in everyday CI; for some languages, such as Java and Kotlin, CI compiles them. A C++ release runs all seven
before it publishes ([§4](#4-how-each-channel-works)). For the other languages `examples-smoke.yml` below runs some of the samples; all of them are run by the local gate
(`scripts/gate/framework-gate.sh`), each language's `samples/<name>/run_sample.sh`, and Node
`npm run test:samples`.

| Workflow | Scope | Matrix |
| --- | --- | --- |
| `framework-cpp.yml` | C++ framework unit and contract tests | Linux x64 and Windows x64; `queue_checks_only` runs Linux alone, `windows_only` runs Windows alone, and `queue_checks_only` wins when both are set |
| `framework-cpp-main-verify.yml` | runs the Linux job of `framework-cpp.yml` when requested; a successful run on the main ref also saves the main vcpkg cache. Compiler outputs stay on the runner's disk | Linux x64 |
| `framework-dotnet.yml` | .NET framework unit, contract, and stream connector tests | 4 RIDs (win-x64, linux-x64, linux-arm64, osx-arm64) × net8.0 Debug / net10.0 Release |
| `framework-node.yml` | Node framework gate, Chromium STREAM e2e, Node↔.NET cross-language smoke | 4 platforms (win-x64, linux-x64, linux-arm64, darwin-arm64) × Node 20/22 |
| `pr-verify.yml` | Core ctest, the public surface of the Core static library, C++ and Python binding smoke, Java framework unit and contract tests, Node framework build and type check, .NET framework build, Windows x64 static contracts, Framework source format. Only the jobs that use a changed file run (below) | ubuntu-24.04; only the Windows static contract job runs on windows-2022 |
| `build.yml` | Core build and verification (also the release workflow) | 4 platforms |
| `framework-tutorial.yml` | verifies the tutorial and quickstart **with the published packages, after publish**: `framework-release.yml` and `release-dotnet.yml` call it with `workflow_call(language)` once the registry index (npm view / Maven Central pom / nuget flatcontainer / GitHub Release asset, up to 30 min) serves the version. For C++ they call it only on a tag push. PRs and main pushes do not run it — a change that uses an unpublished API cannot pass before its release (#997); otherwise run it by hand | ubuntu-24.04, four languages |
| `framework-templates.yml` | genre template builds and Docker e2e. A request chooses `source=public` (post-release check, §6) or `source=local` (packages built from the commit) | ubuntu-24.04, five languages |
| `examples-smoke.yml` | builds and runs the exported examples trees in jobs with no checkout, from the README commands alone (quickstart, tutorial start and verify, samples; all seven for C++); called by `framework-release.yml` in a run that builds all four C++ platforms, on the files that run built, and by `examples-mirror.yml` before the push, on the published packages; and on request for a chosen tag | ubuntu-24.04 for all five languages; windows-2022 for dotnet, java and kotlin; windows-2025 for cpp |
| `docs.yml` | documentation site build and deploy | ubuntu |

`framework-java.yml` splits the tests of each platform over several jobs (groups). `layout` in `scripts/ci/framework-java-test.sh` defines the groups of each platform and what each one runs, and the `Compare Linux and Windows Java results` job merges the results of the groups and fails when a test task has no results or a test class ran in two groups. The `framework-java-results-<platform>-<group>` artifact of each group collects each Java module's `build/test-events/<task>.log` (per-test STARTED, ENDED and result) and `build/jvm-crashes/<task>/hs_err_pid*.log` (JVM crash reports), including when tests fail.

`pr-verify.yml` compares the branch with the base of its PR (main without a PR) and runs only the jobs that
use a changed file. The tests of the CI and release scripts always run. `scripts/ci/pr_verify_select.py` defines the files each job uses, and the run summary lists the selected and
skipped jobs with the reason. Every job runs when the workflow is started on main, when `full` is on, or when
the changed files cannot be determined, and also when `pr-verify.yml` itself
changed. It starts by itself on a push to main; a branch or a PR runs only on request. Only a run on main saves
the compiled Core outputs to the cache. The Node and .NET jobs build with the binding sources of the checkout and use no
Core library; `framework-node.yml` and `framework-dotnet.yml` run the tests.

The four language workflows (`framework-cpp.yml`, `framework-dotnet.yml`, `framework-java.yml`,
`framework-node.yml`) also build and test on Windows. The Java framework tests of `pr-verify.yml`
run only in its ubuntu job. The windows-2022 job in `pr-verify.yml` runs just the static contract check in
`bindings/tools/verify-windows-x64-contract.ps1` (PowerShell AST parse, version pins, x64 payload
paths, sample runner inventory); it builds and tests nothing. Closing that gap is
[#367](https://github.com/zlink-systems/zlink/issues/367).

The CI workflows use a per-ref `concurrency` group, so a newer run on the same branch cancels the
run in progress (no matrix pile-up, no runner starvation for releases). Release workflows are never
cancelled. Neither is `pr-verify.yml` on main: the run in progress finishes, and only the newest of the
runs that waited behind it follows.
Windows jobs set up MSVC through `.github/actions/msvc-env` (composite, no Node runtime). .NET tests
run once through `scripts/ci/dotnet-test.sh`, and failed tests are not rerun: one failure is a
defect to fix. Several processes share most of the Framework unit tests. `scripts/ci/dotnet-test-parts.py`
defines the split, and the run fails when a test method did not run or ran in two processes.

## 9. Local vs. workflow responsibilities

- Local: version bump (`sync-version.py`), CHANGELOG and release notes, tag push, dispatch, result
  checks, Conan/vcpkg recipe updates with local verification (`conan create`, `vcpkg install`).
- Never local: `npm publish`, `dotnet nuget push`, Central uploads, signing; only the first version of a new npm package is published by hand. Secrets exist only as
  GitHub repository secrets; documents and logs record names, never values.

## 10. Related records

- [Packaging procedure](./packaging.md)
- [Release notes](./release-notes/)
- [PR drafts](./pr-drafts/) — ConanCenter #30935, vcpkg #53846
