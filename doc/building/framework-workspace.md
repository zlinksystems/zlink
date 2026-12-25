# Framework Workspace Layout

This document collects in one place what the framework repository builds by default, what is
opt-in, how the samples and the bindings are referenced, and which presets open the C++ tree.
These decisions were fixed on 2026-09-09; when the layout changes, update this document first.

- Build script locations and the release path: [Build and release pipeline](./release-pipeline.md)
- Why bindings are consumed as packages: [Framework/bindings dependency boundary](./framework-bindings-dependency-boundary.ko.md)
- Version number rules: [Versioning policy](./versioning.md)

## 1. What the default build includes and excludes

The framework's default build, CI and release include only the **runtime libraries, unit tests and
the `cross-language` e2e host**. The following two are excluded from the default and run
through their dedicated run scripts. The samples that a release workflow runs before it publishes are in the
[release guide §4](release-pipeline.md#4-how-each-channel-works).

| Target | Location | How to run |
|---|---|---|
| The seven samples (Bingo, DeliveryDispatch, GameQuest, ShoppingMall, SupportChat, TicTacToe, ZoneWorld) | `framework/languages/<lang>/samples/<name>/` | per-sample `run_sample.sh` / `.ps1` (one sample per run), Node `npm run sample` |

Per language, "excluded from the default" means the following.

| Language | Default build unit | How samples stay out |
|---|---|---|
| .NET | CI and release build only `Zlink.Framework.ci.slnf` (16 projects) | The developer `Zlink.Framework.sln` carries the sample projects so the IDE can open them, but CI and release use the slnf only. Each sample also opens through `samples/<name>/<name>.sln` |
| Node.js | `npm run verify:ci` (workspace `packages/*`) | Samples are standalone packages outside the workspace. `npm run test:samples`, `npm run lint:samples` and `npm run verify:samples` run only in `verify:release` and `framework-gate.sh` |
| Java/Kotlin | Modules of the root `settings.gradle.kts` | Samples are the `samples/` composite build. The root build registers the composite without running its tasks, and CI and release skip the registration with `-Pzlink.includeSamples=false`. Java CI instead runs `./gradlew -p samples classes` as its own step, so a sample call site that drifts from the public API fails to compile there (issue #515). Run `bash scripts/wire/fetch-wire.sh` once before building to fetch the wire files into `framework/runtime/wire/` |
| C++ | `ZLINK_FRAMEWORK_CPP_BUILD_SAMPLES=OFF`, `ZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE=ON` by default | The run scripts pass the option they need as `ON` and build in the same build tree |

## 2. The two sample modes

There is one sample source; it behaves in one of two modes depending on where it is opened.

| Mode | Condition | Framework reference | Bindings reference |
|---|---|---|---|
| Developer mode | The sample sits inside the repository under `framework/languages/<lang>/samples/` | The repository's framework source (ProjectReference, composite build, workspace link, `add_subdirectory`) | The per-language default of §3 |
| User mode | The sample directory was copied outside the repository, or the override is given | The published framework package (`0.10.0`) | The published bindings package (`0.17.6`) |

The mode is detected automatically. The override exists only to check user mode from inside the
repository.

| Language | Detection | Force user mode | Copy out of the repository |
|---|---|---|---|
| .NET | `props/ZLink.FrameworkReference.props` (imported by samples and perf) checks whether `../src/Zlink.Framework/Zlink.Framework.csproj` exists | `-p:ZLinkSampleUseLocalSource=false` | `scripts/local-package/dotnet/prepare-sample.sh <Sample> <dest>` (`.ps1` likewise) |
| Node.js | `samples/scripts/prepare-sample-dependencies.mjs` finds the parent workspace (`@zlink-systems/node-framework-workspace`) | `ZLINK_NODE_SAMPLES_PACKAGE_MODE=1` | Copy the sample directory (`samples/<Name>.Ts`) as is, then `npm install` |
| Java/Kotlin | `samples/gradle/zlink-sample-dependencies.settings.gradle.kts` finds the framework `settings.gradle.kts` above it | `-Pzlink.samples.packageMode=true` (`-Pzlink.frameworkVersion`, `-Pzlink.bindingsVersion` pin versions) | Copy the whole `samples/` directory |
| C++ | The sample `CMakeLists.txt` finds `../../CMakeLists.txt` and `framework/include/zlink/framework.hpp` | `-DZLINK_FRAMEWORK_CPP_SAMPLES_PACKAGE_MODE=ON` | Copy `samples/<Name>/`. Its `vcpkg.json` and `conanfile.txt` require `zlink` and `zlink-framework` |

C++ user mode is complete once the `zlink-framework` vcpkg port and Conan recipe install from the
public assets. Today the port and recipe live in the repository overlay (`vcpkg/ports/`,
`framework/languages/cpp/packaging/conan/`); until the public assets are republished and the
checksums updated, C++ samples build only in developer mode inside the repository.

## 3. Bindings: package by default, source as opt-in

The framework references the bindings as **published packages**. Source references are switched on
only while changing binding sources and checking them through the framework. A source reference
cannot be combined with sample user mode.

| Language | Default (package) | Source switch |
|---|---|---|
| .NET | NuGet `Zlink` (the local feed under `ZLINK_LOCAL_PACKAGE_ROOT/nuget` or `.artifacts/{wsl,windows}/nuget` is added automatically) | `-p:ZLinkUseBindingsSource=true` |
| Node.js | npm `@zlink-systems/zlink` | `ZLINK_NODE_USE_BINDINGS_SOURCE=1`, or `npm run use:bindings-source` / `npm run use:bindings-package` |
| Java/Kotlin | Maven `systems.zlink:zlink` | `ZLINK_JAVA_BINDINGS_SOURCE=<path to bindings/java>` |
| C++ | The installed `zlink_cpp` CMake package (`find_package(zlink_cpp <version> EXACT)`) | `-DZLINK_FRAMEWORK_CPP_USE_BINDINGS_SOURCE=ON` |

Unreleased binding packages are built with the [local package guide](../../scripts/local-package/README.ko.md)
and pointed to with `ZLINK_LOCAL_PACKAGE_ROOT`. In user mode the Java and Kotlin samples also read `maven` under
that directory before the public registry when the variable is set.

## 4. C++ presets and dependency setup

The C++ framework opens through the configure presets in `framework/languages/cpp/CMakePresets.json`.
Preset names follow the IDE or platform; the option bundles are `dev` and `ci`.

| Preset | Use | Generator | Notes |
|---|---|---|---|
| `vs2022` | Visual Studio 2022 | Visual Studio 17 2022 | CMake generates the `.sln`; there is no separate generator script |
| `windows-ninja` | Windows terminal, VS Code, CLion | Ninja | |
| `linux-ninja` | Linux, WSL | Ninja | |
| `macos-ninja` | Apple Silicon Mac | Ninja | `arm64-osx` triplet. Intel Mac is unsupported from Core up |
| `dev` | Repository development | Ninja | samples, tests, foundation tests and cross-language all `ON` |
| `ci` | CI and release verification | Ninja | samples `OFF`, tests and cross-language `ON` |

Every preset uses the vcpkg toolchain under `VCPKG_ROOT` and the repository overlay ports
(`vcpkg/ports`). One bootstrap script prepares them.

```bash
source scripts/dev/bootstrap-cpp.sh        # clones vcpkg into ~/.cache/zlink/vcpkg and sets VCPKG_ROOT and VCPKG_OVERLAY_PORTS
cmake --preset linux-ninja -S framework/languages/cpp
cmake --build --preset linux-ninja
```

```powershell
. scripts/dev/bootstrap-cpp.ps1
cmake --preset vs2022 -S framework/languages/cpp
```

Add `--conan` for Conan. Conan is used from a standalone sample (`conanfile.txt`): `conan install`
followed by `cmake --preset conan`. The repository build defaults to the vcpkg manifest.

Each sample directory carries presets with the same names, so one sample can be opened alone in an
IDE.

### Building only the tests you pick

Hundreds of tests read each internal header. While developing, you can rebuild only the product and the tests you are working on.

```powershell
framework/languages/cpp/build-windows.ps1 -IncludeTests -Configuration Release -OnlyTests '^test_cpp_framework_fanout_subscription$'
```

```bash
cmake --preset linux-ninja -S framework/languages/cpp -DZLINK_FRAMEWORK_CPP_ONLY_TESTS='^test_cpp_framework_fanout_subscription$'
cmake --build framework/languages/cpp/build/linux-ninja --target zlink_framework zlink_cpp_picked_tests
```

- The value is a regular expression matched against the names of tests and of their targets. Matching no test is an error.
- CTest still lists every test. Run the picked ones with `ctest --test-dir <build folder> -R '<regex>'`. The others fail or run from an old executable.
- When the picked tests pass, the others are still unchecked. CI always builds and runs all of them.
- `build-windows.ps1` builds everything again when run without `-OnlyTests`. With CMake alone the value stays until you clear it with `-DZLINK_FRAMEWORK_CPP_ONLY_TESTS=`.

Compiling sources together is faster still. Shared headers are read and templates expanded once for each batch.

```powershell
framework/languages/cpp/build-windows.ps1 -IncludeTests -Configuration Release -BatchKB 256 -OnlyTests '^test_cpp_framework_fanout_subscription$'
```

With CMake itself, pass `-DZLINK_FRAMEWORK_CPP_BATCH_KB=256`. The value is the size in KB of the sources in one batch. The default, `0`, compiles each source alone.

- An edit of one source compiles its whole batch again. To edit one `.cpp` over and over, a build folder without batches is faster.
- One compiler uses up to almost 6 GB of memory. If memory runs short, lower the value or `-Parallel`.
- Two sources of a batch that use one file-local name for different things can fail to compile. Rename one, or add its source to `ZLINK_FRAMEWORK_CPP_UNBATCHED_SOURCES` in `cmake/zlink-cpp-batches.cmake` to compile it apart from the others.
- Batches are laid out when CMake configures. After sources have grown, configure again to split them anew. A single source larger than the value is a batch of its own.
- All test sources share one set of include paths, definitions and options, also those compiled apart. Only a build without batches shows that a test lacks one of its own.
- A build that installs (`ZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=ON`) cannot be batched.

### Source scan gate before a PR

Before opening a C++ PR, run the standalone source scan gate:

```bash
bash scripts/ci/framework-cpp-source-scan-gate.sh
```

It compiles and runs `test_cpp_framework_source_scan_gate.cpp` as a pure C++20 STL binary with `${CXX:-c++}` in a temporary directory, with no Conan, vcpkg, CMake, or Framework build required. It is not run in PR Verify; it runs daily in `framework-release.yml` when `target` is `cpp` or `all` (alongside the full CTest run in `framework-cpp.yml`).

## 5. WSL and Windows

Commands are the same on WSL and Windows. The only differences are the script extension
(`.sh`/`.ps1`) and the preset name (`linux-ninja` versus `windows-ninja` or `vs2022`). Local package
outputs are split into `.artifacts/wsl/` and `.artifacts/windows/` and never mix.
