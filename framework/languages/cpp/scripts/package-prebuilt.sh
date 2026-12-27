#!/usr/bin/env bash
# Build and verify a shared Framework C++ archive for the current release host.
set -euo pipefail

platform=""
update_lock=0
test_etcd=0
output_arg=""
usage() {
  echo "usage: $0 [--test-etcd] [--platform PLATFORM] <output-dir> | --update-lock [--platform PLATFORM]" >&2
}
while [[ $# -gt 0 ]]; do
  case "$1" in
    --platform) platform="${2:-}"; shift 2 ;;
    --update-lock) update_lock=1; shift ;;
    --test-etcd) test_etcd=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *)
      [[ -z "$output_arg" ]] || { usage; exit 2; }
      output_arg="$1"
      shift
      ;;
  esac
done
if ((update_lock)); then
  [[ -z "$output_arg" ]] || { usage; exit 2; }
elif [[ -z "$output_arg" ]]; then
  usage
  exit 2
fi

host_os=""
host_arch=""
case "$(uname -s)" in
  Linux*) host_os=linux ;;
  Darwin*) host_os=macos ;;
  MINGW*|MSYS*|CYGWIN*) host_os=windows ;;
  *) echo "unsupported host operating system: $(uname -s)" >&2; exit 2 ;;
esac
case "$(uname -m)" in
  x86_64|amd64) host_arch=x64; conan_arch=x86_64 ;;
  aarch64|arm64) host_arch=arm64; conan_arch=armv8 ;;
  *) echo "unsupported host architecture: $(uname -m)" >&2; exit 2 ;;
esac
host_platform="$host_os-$host_arch"
platform="${platform:-$host_platform}"
case "$platform" in
  linux-x64|linux-arm64|macos-arm64|windows-x64) ;;
  *) echo "unsupported platform: $platform" >&2; exit 2 ;;
esac
[[ "$platform" == "$host_platform" ]] || {
  echo "platform $platform must be built on its matching host (current host: $host_platform)" >&2
  exit 2
}

normalize_path() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -u "$(cygpath -am "$1")"
  elif realpath -m / >/dev/null 2>&1; then
    realpath -m "$1"
  else
    python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "$1"
  fi
}
sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1"
  else
    shasum -a 256 "$1"
  fi
}

if ((update_lock)); then
  # A fresh runner has no cache directory yet; mktemp below needs it.
  output_dir="${HOME}/.cache/zlink"
  mkdir -p "$output_dir"
else
  mkdir -p "$output_arg"
  output_dir="$(normalize_path "$output_arg")"
fi
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source_dir="$(cd "$script_dir/.." && pwd)"
platform_manifest="$source_dir/packaging/prebuilt-platforms.json"
version="$(sed -n 's/^ZLINK_FRAMEWORK_VERSION=//p' "$source_dir/VERSION")"
[[ -n "$version" ]] || { echo "missing framework VERSION" >&2; exit 1; }

command -v conan >/dev/null || { echo "Conan 2 is required" >&2; exit 1; }
command -v cmake >/dev/null || { echo "CMake is required" >&2; exit 1; }
# One compile per core: the macOS runner (3 cores, 7 GB) swapped under a fixed -j8 and took 75 min
# where Linux took 7 (#1005).
build_jobs="${CMAKE_BUILD_PARALLEL_LEVEL:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || sysctl -n hw.ncpu)}"
command -v ninja >/dev/null || { echo "Ninja is required" >&2; exit 1; }
if command -v python3 >/dev/null 2>&1; then
  python_command=python3
elif command -v python >/dev/null 2>&1; then
  python_command=python
else
  echo "Python 3 is required" >&2
  exit 1
fi
IFS='|' read -r c_compiler cxx_compiler compiler_version <<<"$("$python_command" - "$platform_manifest" "$platform" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as manifest_file:
    matches = [entry for entry in json.load(manifest_file)["include"]
               if entry["platform"] == sys.argv[2]]
if len(matches) != 1:
    raise SystemExit(f"expected one platform entry for {sys.argv[2]}")
entry = matches[0]
print("|".join((entry["c_compiler"], entry["cxx_compiler"],
                entry.get("compiler_version", ""))))
PY
)"
if (( ! update_lock )); then
  : "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX:?set the Core prebuilt prefix}"
  : "${ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX:?set the zlink-cpp prebuilt prefix}"
  core_input="$(normalize_path "$ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX")"
  cpp_input="$(normalize_path "$ZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX")"
  [[ -d "$core_input" ]] || { echo "Core prefix not found: $core_input" >&2; exit 1; }
  [[ -d "$cpp_input" ]] || { echo "zlink-cpp prefix not found: $cpp_input" >&2; exit 1; }
  # Core does not ship zlink_udp_issuer, so these platforms take it from an
  # install of core/udp (-DBUILD_SHARED_LIBS=ON -DZLINK_UDP_CRYPTO=openssl, or sodium on macOS).
  case "$platform" in
    linux-x64|linux-arm64) issuer_file=lib/libzlink_udp_issuer.so ;;
    macos-arm64) issuer_file=lib/libzlink_udp_issuer.dylib ;;
    windows-x64) issuer_file=bin/zlink_udp_issuer.dll ;;
    *) issuer_file="" ;;
  esac
  issuer_args=()
  if [[ -n "$issuer_file" ]]; then
    : "${ZLINK_FRAMEWORK_CPP_UDP_ISSUER_PREFIX:?set the zlink_udp_issuer install prefix for $platform}"
    issuer_input="$(normalize_path "$ZLINK_FRAMEWORK_CPP_UDP_ISSUER_PREFIX")"
    [[ -f "$issuer_input/$issuer_file" ]] || {
      echo "zlink_udp_issuer prefix has no $issuer_file: $issuer_input" >&2; exit 1;
    }
    issuer_args=(-DZLINK_FRAMEWORK_CPP_UDP_ISSUER_PREFIX="$issuer_input"
                 -DZLINK_FRAMEWORK_CPP_REQUIRE_UDP_ISSUER=ON)
  fi
fi

work_dir="$(mktemp -d "$output_dir/.zlink-framework-cpp-package.XXXXXXXX")"
trap 'rm -rf "$work_dir"' EXIT
build_dir="$work_dir/build"
prefix="$work_dir/zlink-framework-cpp-$version-$platform"
conan_dir="$work_dir/conan"
conan_generators="$conan_dir/generators"
conan_profile="$conan_dir/zlink-bootstrap"
recipe="$source_dir/packaging/conan/conanfile.py"
lockfile="$source_dir/packaging/conan/conan.$platform.lock"
package_lockfile="$source_dir/packaging/conan/conan.$platform.packages.json"
staged_core_prefix="$work_dir/core-prefix"
staged_cpp_prefix="$work_dir/cpp-prefix"
mkdir -p "$conan_generators" "$staged_core_prefix" "$staged_cpp_prefix"

# This wrapper imports the recipe so dependency names, versions and options
# continue to have one owner. zlink-cpp is a staged first-party input.
"$python_command" - "$recipe" "$conan_dir/conanfile.py" <<'PY'
import pathlib
import sys

recipe = pathlib.Path(sys.argv[1]).resolve()
pathlib.Path(sys.argv[2]).write_text(f'''from conan import ConanFile
from conan.tools.cmake import CMakeToolchain
import sys

sys.path.insert(0, {str(recipe.parent)!r})
from conanfile import (
    ZLINK_FRAMEWORK_CPP_THIRD_PARTY_REQUIREMENTS, ZlinkFrameworkConan,
    generate_framework_cmake,
)

class ZlinkBootstrap(ConanFile):
    name = "zlink-bootstrap"
    version = "0"
    settings = "os", "arch", "compiler", "build_type"
    default_options = {{key: value for key, value in ZlinkFrameworkConan.default_options.items() if "/" in key}}

    def requirements(self):
        for requirement in ZLINK_FRAMEWORK_CPP_THIRD_PARTY_REQUIREMENTS:
            self.requires(requirement, transitive_headers=True, transitive_libs=True)

    def generate(self):
        generate_framework_cmake(self, CMakeToolchain(self))
''', encoding='utf-8', newline='\n')
# The archive ships these packages for consumers' own direct use (the Framework
# configs' nlohmann_json and OpenTelemetry API, the samples' Boost.Asio and
# Bingo's Protobuf schema); every other third-party library is embedded privately in the shared libraries.
consumer = pathlib.Path(sys.argv[2]).parent / "consumer"
consumer.mkdir(exist_ok=True)
(consumer / "conanfile.py").write_text(f'''from conan import ConanFile
import sys

sys.path.insert(0, {str(recipe.parent)!r})
from conanfile import ZLINK_FRAMEWORK_CPP_THIRD_PARTY_REQUIREMENTS, ZlinkFrameworkConan

CONSUMER_PACKAGES = ("nlohmann_json", "boost", "protobuf", "opentelemetry-cpp")

class ZlinkConsumer(ConanFile):
    name = "zlink-consumer"
    version = "0"
    settings = "os", "arch", "compiler", "build_type"
    default_options = {{key: value for key, value in ZlinkFrameworkConan.default_options.items() if "/" in key}}
    generators = "CMakeDeps"

    def requirements(self):
        for requirement in ZLINK_FRAMEWORK_CPP_THIRD_PARTY_REQUIREMENTS:
            if requirement.split("/")[0] in CONSUMER_PACKAGES:
                self.requires(requirement)
''', encoding='utf-8', newline='\n')
PY

compiler_args=()
case "$platform" in
  linux-*)
    command -v "$c_compiler" >/dev/null || { echo "$c_compiler is required for $platform" >&2; exit 1; }
    command -v "$cxx_compiler" >/dev/null || { echo "$cxx_compiler is required for $platform" >&2; exit 1; }
    gcc_version="$("$cxx_compiler" -dumpfullversion -dumpversion)"
    gcc_version="${gcc_version%%.*}"
    [[ "$gcc_version" == 13 ]] || { echo "$platform requires GCC 13, found $gcc_version" >&2; exit 1; }
    cat >"$conan_profile" <<EOF
[settings]
os=Linux
arch=$conan_arch
build_type=Release
compiler=gcc
compiler.version=$gcc_version
compiler.libcxx=libstdc++11
compiler.cppstd=gnu20
*:compiler.cppstd=gnu17
zlink-bootstrap/*:compiler.cppstd=gnu20

[conf]
tools.build:compiler_executables={"c": "$c_compiler", "cpp": "$cxx_compiler"}
EOF
    compiler_args=(-DCMAKE_C_COMPILER="$c_compiler" -DCMAKE_CXX_COMPILER="$cxx_compiler")
    ;;
  macos-arm64)
    command -v "$cxx_compiler" >/dev/null || { echo "Apple clang is required" >&2; exit 1; }
    apple_clang_version="$("$cxx_compiler" --version | sed -n 's/^Apple clang version \([0-9][0-9]*\).*/\1/p' | head -n1)"
    [[ -n "$apple_clang_version" ]] || { echo "could not determine Apple clang version" >&2; exit 1; }
    cat >"$conan_profile" <<EOF
[settings]
os=Macos
arch=armv8
build_type=Release
compiler=apple-clang
compiler.version=$apple_clang_version
compiler.libcxx=libc++
compiler.cppstd=gnu20
*:compiler.cppstd=gnu17
zlink-bootstrap/*:compiler.cppstd=gnu20

[conf]
tools.build:compiler_executables={"c": "$c_compiler", "cpp": "$cxx_compiler"}
EOF
    compiler_args=(-DCMAKE_C_COMPILER="$c_compiler" -DCMAKE_CXX_COMPILER="$cxx_compiler")
    ;;
  windows-x64)
    command -v "$cxx_compiler" >/dev/null || { echo "MSVC cl.exe is required; run from an initialized VS 2022 environment" >&2; exit 1; }
    [[ "$compiler_version" =~ ^19[0-9]$ ]] || { echo "prebuilt-platforms.json must pin the Conan MSVC version" >&2; exit 1; }
    [[ -n "${VSINSTALLDIR:-}" ]] || { echo "VSINSTALLDIR is required to verify the MSVC toolset" >&2; exit 1; }
    vc_version_file="$(cygpath -u "$VSINSTALLDIR")/VC/Auxiliary/Build/Microsoft.VCToolsVersion.default.txt"
    vc_toolset="$(tr -d '\r\n' <"$vc_version_file")"
    [[ "$vc_toolset" =~ ^14\.([0-9])[0-9]\. ]] || { echo "could not determine the MSVC toolset version" >&2; exit 1; }
    detected_msvc_version="19${BASH_REMATCH[1]}"
    [[ "$detected_msvc_version" == "$compiler_version" ]] || {
      echo "windows-x64 requires MSVC $compiler_version, found $detected_msvc_version ($vc_toolset)" >&2
      exit 1
    }
    cat >"$conan_profile" <<EOF
[settings]
os=Windows
arch=x86_64
build_type=Release
compiler=msvc
compiler.version=$compiler_version
compiler.runtime=dynamic
compiler.cppstd=20
*:compiler.cppstd=17
zlink-bootstrap/*:compiler.cppstd=20

[conf]
tools.cmake.cmaketoolchain:generator=Ninja
EOF
    compiler_args=(-DCMAKE_C_COMPILER="$c_compiler" -DCMAKE_CXX_COMPILER="$cxx_compiler")
    ;;
esac

candidate_lockfile="$conan_dir/conan.lock"
if ((update_lock)); then
  conan lock create "$conan_dir" \
    "--profile:host=$conan_profile" \
    "--profile:build=$conan_profile" \
    "--lockfile-out=$candidate_lockfile"
else
  [[ -f "$lockfile" ]] || { echo "missing $lockfile; run $0 --update-lock --platform $platform on that host" >&2; exit 1; }
  cp "$lockfile" "$candidate_lockfile"
fi
candidate_package_lockfile="$conan_dir/conan.packages.json"

write_package_lockfile() {
  local input_lockfile="$1"
  local output_lockfile="$2"
  local graph_file="$conan_dir/graph.json"
  conan graph info "$conan_dir" \
    "--profile:host=$conan_profile" \
    "--profile:build=$conan_profile" \
    "--lockfile=$input_lockfile" \
    --format=json >"$graph_file"
  "$python_command" - "$graph_file" "$output_lockfile" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as graph_file:
    nodes = json.load(graph_file)["graph"]["nodes"].values()
packages = sorted({
    (node["ref"], node["package_id"])
    for node in nodes
    if node.get("ref") and node.get("package_id")
    and node.get("binary") != "Skip"
    and not node["ref"].startswith("zlink-bootstrap/")
})
if not packages:
    raise SystemExit("Conan graph did not resolve binary packages")
with open(sys.argv[2], "w", encoding="utf-8", newline="\n") as output_file:
    json.dump({"version": 1, "packages": [
        {"ref": ref, "package_id": package_id}
        for ref, package_id in packages
    ]}, output_file, indent=2)
    output_file.write("\n")
PY
}

conan install "$conan_dir" \
  "--profile:host=$conan_profile" \
  "--profile:build=$conan_profile" \
  "--lockfile=$candidate_lockfile" \
  --build=missing \
  --output-folder "$conan_generators"
write_package_lockfile "$candidate_lockfile" "$candidate_package_lockfile"
if ((update_lock)); then
  cp "$candidate_lockfile" "$lockfile"
  cp "$candidate_package_lockfile" "$package_lockfile"
  echo "updated $lockfile and $package_lockfile"
  exit 0
fi
if [[ ! -f "$package_lockfile" ]] || ! "$python_command" - "$candidate_package_lockfile" "$package_lockfile" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as candidate_file:
    candidate = json.load(candidate_file)
with open(sys.argv[2], encoding="utf-8") as committed_file:
    committed = json.load(committed_file)

def package_set(document):
    return {
        (package["ref"], package["package_id"])
        for package in document.get("packages", [])
    }

matches = (candidate.get("version") == committed.get("version") and
           package_set(candidate) == package_set(committed))
raise SystemExit(0 if matches else 1)
PY
then
  echo "Conan packages file to commit: $package_lockfile" >&2
  echo "----- BEGIN $package_lockfile -----" >&2
  cat "$candidate_package_lockfile" >&2
  echo "----- END $package_lockfile -----" >&2
  echo "run '$0 --update-lock --platform $platform' on $platform and commit both platform pin files" >&2
  exit 1
fi
# Core's staged config resolves OpenSSL with CMake's FindOpenSSL module, so
# OpenSSL is staged at the prefix root. The consumer packages are a Conan
# deployment with relocatable CMakeDeps configs under <prefix>/cmake, a
# location find_package searches for every CMAKE_PREFIX_PATH entry. Consumers
# need only this archive on CMAKE_PREFIX_PATH.
conan_package_folder() {
  local package_name="$1"
  local package_reference
  local package_folder_raw
  package_reference="$("$python_command" - "$conan_dir/graph.json" "$package_name" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as graph_file:
    nodes = json.load(graph_file)["graph"]["nodes"].values()
packages = [
    f'{node["ref"]}:{node["package_id"]}#{node["prev"]}'
    for node in nodes
    if node.get("ref", "").startswith(f"{sys.argv[2]}/")
    and node.get("package_id")
    and node.get("prev")
]
if len(packages) != 1:
    raise SystemExit(f"expected one {sys.argv[2]} package, found {len(packages)}")
print(packages[0])
PY
)"
  package_folder_raw="$(conan cache path "$package_reference")"
  normalize_path "$package_folder_raw"
}
openssl_package_folder="$(conan_package_folder openssl)"
mkdir -p "$prefix/include" "$prefix/lib"
cp -aL "$openssl_package_folder/include/." "$prefix/include/"
cp -aL "$openssl_package_folder/lib/." "$prefix/lib/"
conan install "$conan_dir/consumer" \
  "--profile:host=$conan_profile" \
  "--profile:build=$conan_profile" \
  "--lockfile=$candidate_lockfile" \
  --build=never \
  --deployer=full_deploy \
  --output-folder "$prefix/cmake"
find "$prefix/cmake" -maxdepth 1 -type f \( -name '*.sh' -o -name '*.bat' -o -name '*.ps1' \) -delete
# The deployed CONFIG resolves protoc relative to the consumer archive.
for protoc_target in "$prefix"/cmake/full_deploy/host/protobuf/*/*/*/lib/cmake/protobuf/protobuf-conan-protoc-target.cmake; do
  [[ -f "$protoc_target" ]] || { echo "missing deployed protobuf protoc target" >&2; exit 1; }
  cat >"$protoc_target" <<'CMAKE'
if(NOT TARGET protobuf::protoc)
  add_executable(protobuf::protoc IMPORTED)
  set_property(TARGET protobuf::protoc PROPERTY IMPORTED_LOCATION
    "${CMAKE_CURRENT_LIST_DIR}/../../../bin/protoc${CMAKE_EXECUTABLE_SUFFIX}")
endif()
CMAKE
done
# CMakeDeps gives the include folders and libraries to applications of the deployed configuration
# only. The archive has one configuration, so it serves the Debug and RelWithDebInfo ones too. CMake
# takes the library of another configuration only when IMPORTED_CONFIGURATIONS names that one.
"$python_command" - "$prefix/cmake" <<'PY'
import pathlib
import sys

folder = pathlib.Path(sys.argv[1])
for config in folder.glob("*.cmake"):
    text = config.read_bytes()
    config.write_bytes(text.replace(b"$<$<CONFIG:Release>:", b"$<1:"))
macros = folder / "cmakedeps_macros.cmake"
text = macros.read_bytes()
location = b"PROPERTIES IMPORTED_LOCATION${config_suffix}"
if location not in text:
    raise SystemExit(f"{macros} does not set the library locations as expected")
macros.write_bytes(text.replace(location, b"PROPERTIES IMPORTED_CONFIGURATIONS RELEASE " + location[11:]))
PY

# Preserve the Core archive's relative library symlinks as part of its runtime
# closure. Core release packaging owns making those links relocatable.
cp -a "$core_input/." "$staged_core_prefix/"
cp -aL "$cpp_input/." "$staged_cpp_prefix/"

configure_args=(
  -G Ninja
  -DCMAKE_BUILD_TYPE=Release
  -DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON
  "${compiler_args[@]}"
  -DCMAKE_CXX_STANDARD=20
  -DCMAKE_CXX_STANDARD_REQUIRED=ON
  -DCMAKE_TOOLCHAIN_FILE="$conan_generators/conan_toolchain.cmake"
  -DZLINK_FRAMEWORK_CPP_USE_SYSTEM_BOOST=ON
  -DZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX="$staged_core_prefix"
  -DZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CPP_PREFIX="$staged_cpp_prefix"
  -DZLINK_FRAMEWORK_CPP_BUILD_TESTS=OFF
  -DZLINK_FRAMEWORK_CPP_BUILD_FOUNDATION_TESTS=OFF
  -DZLINK_FRAMEWORK_CPP_BUILD_SAMPLES=OFF
  -DZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE=OFF
  -DZLINK_STREAM_CONNECTOR_BUILD_E2E_CLIENT=ON
  -DZLINK_STREAM_CONNECTOR_BUILD_UNREAL=OFF
  -DZLINK_STREAM_CONNECTOR_BUILD_GODOT=OFF
  -DZLINK_STREAM_CONNECTOR_BUILD_AXMOL=OFF
)
if ((test_etcd)); then
  configure_args+=(-DZLINK_FRAMEWORK_CPP_BUILD_TESTS=ON)
  if [[ "$platform" == macos-arm64 ]]; then
    configure_args+=("-DGTest_DIR=$(brew --prefix googletest)/lib/cmake/GTest")
  fi
fi
shared_mode=ON
if ((test_etcd)); then
  shared_mode=OFF
fi
cmake -S "$source_dir" -B "$build_dir" "${configure_args[@]}" \
  -DCMAKE_INSTALL_PREFIX="$prefix" \
  -DZLINK_FRAMEWORK_CPP_SHARED="$shared_mode" \
  ${issuer_args[@]+"${issuer_args[@]}"}
"$python_command" "$script_dir/verify-conan-protoc.py" \
  "$build_dir" "$conan_generators/zlink-conan-protobuf.json"
if ((test_etcd)); then
  cmake --build "$build_dir" --parallel "$build_jobs" --target test_cpp_framework_locations_etcd
  ctest --test-dir "$build_dir" --output-on-failure -R '^test_cpp_framework_locations_etcd$'
  exit 0
else
  cmake --build "$build_dir" --parallel "$build_jobs"
fi
cmake --install "$build_dir"
"$python_command" "$script_dir/collect-licenses.py" "$conan_dir/graph.json" "$prefix"
"$python_command" "$script_dir/write-package-requirements.py" "$platform" "$prefix"

libraries=(
  zlink_framework zlink_framework_locations_redis zlink_framework_locations_etcd
  zlink_http_client zlink_stream_connector
)
# Check defined exports, not imports from other shipped libraries. A zlink type
# can also appear in a C++ template instantiation outside the zlink namespace.
verify_framework_exports() {
  local library="$1"
  local exports="$2"
  local zlink_symbol_pattern="$3"
  local allowed_pattern="${4:-$zlink_symbol_pattern}"
  local unexpected
  grep -Eq "$zlink_symbol_pattern" <<<"$exports" || {
    echo "no zlink C++ exports found in $library" >&2; exit 1;
  }
  unexpected="$(grep -Evm1 "$allowed_pattern" <<<"$exports" || true)"
  [[ -z "$unexpected" ]] || {
    echo "non-zlink dynamic export found in $library: $unexpected" >&2; exit 1;
  }
}
case "$platform" in
  linux-*)
    for library in "${libraries[@]}"; do
      binary="$prefix/lib/lib${library}.so"
      [[ -f "$binary" ]] || { echo "missing shared library: $binary" >&2; exit 1; }
      exports="$(nm -D --defined-only --format=posix "$binary" | awk '{print $1}')"
      verify_framework_exports "$library" "$exports" '^_Z.*5zlink'
      "$python_command" "$source_dir/scripts/verify-apple-exports.py"         "$source_dir/cmake/zlink-framework-shared-symbols.map" "$binary"
    done
    core_needed="$(readelf -d "$prefix/lib/libzlink_framework.so" |
      sed -n 's/.*Shared library: \[\(libzlink[.]so[^]]*\)\].*/\1/p' | head -n1)"
    [[ -n "$core_needed" ]] || {
      echo "Framework shared library has no Core runtime dependency" >&2; exit 1;
    }
    [[ -e "$prefix/lib/$core_needed" ]] || {
      echo "unresolved dependency in clean prefix: libzlink_framework.so -> $core_needed" >&2
      exit 1
    }
    if [[ -n "${issuer_file:-}" ]]; then
      readelf -d "$prefix/lib/libzlink_framework.so" |
        grep -Fq 'Shared library: [libzlink_udp_issuer.so]' || {
        echo "libzlink_framework.so does not link libzlink_udp_issuer.so" >&2; exit 1;
      }
    fi
    ;;
  macos-arm64)
    macos_install_name() {
      otool -D "$1" | tail -n +2 | head -n1
    }
    verify_macos_dependency() {
      local binary="$1"
      local reference="$2"
      local dependency_path
      local rpath
      local rpath_found=0

      case "$reference" in
        @loader_path/*)
          dependency_path="$(normalize_path "$(dirname "$binary")/${reference#@loader_path/}")"
          ;;
        @rpath/*)
          while IFS= read -r rpath; do
            rpath_found=1
            case "$rpath" in
              @loader_path|@loader_path/*) ;;
              *)
                echo "non-loader-relative LC_RPATH in $(basename "$binary"): $rpath" >&2
                exit 1
                ;;
            esac
          done < <(otool -l "$binary" | awk '
            $1 == "cmd" && $2 == "LC_RPATH" { in_rpath = 1; next }
            in_rpath && $1 == "path" { print $2; in_rpath = 0 }
          ')
          ((rpath_found)) || {
            echo "missing LC_RPATH for a dependency in $(basename "$binary"): $reference" >&2
            exit 1
          }
          dependency_path="$prefix/lib/${reference#@rpath/}"
          ;;
        *)
          echo "non-relocatable dependency in $(basename "$binary"): $reference" >&2
          exit 1
          ;;
      esac

      [[ -e "$dependency_path" ]] || {
        echo "unresolved dependency in clean prefix: $(basename "$binary") -> $reference" >&2
        exit 1
      }
    }
    for library in "${libraries[@]}"; do
      binary="$(find "$prefix/lib" -maxdepth 1 -type f -name "lib${library}.*dylib" | head -n1)"
      [[ -n "$binary" ]] || { echo "missing shared library: lib${library}.dylib" >&2; exit 1; }
      exports="$(nm -gU "$binary" | awk '{print $NF}')"
      verify_framework_exports "$library" "$exports" '^__Z.*5zlink'
    done
    # A program takes over the install name of what it links. A library that a CMake target names
    # therefore needs @rpath: in a program, @loader_path is the folder of the program.
    linked_libraries="$(sed -n 's|.*IMPORTED_LOCATION[A-Z_]* "${_IMPORT_PREFIX}/lib/\([^"]*[.]dylib\)".*|\1|p' \
      "$prefix"/lib/cmake/*/*Targets*.cmake | sort -u)"
    [[ -n "$linked_libraries" ]] || { echo "no CMake target names a dylib" >&2; exit 1; }
    while IFS= read -r library; do
      install_name="$(macos_install_name "$prefix/lib/$library")"
      [[ "$install_name" == @rpath/* && -e "$prefix/lib/${install_name#@rpath/}" ]] || {
        echo "programs link $library, so its install name must be @rpath/<file>: $install_name" >&2
        exit 1
      }
    done <<<"$linked_libraries"
    while IFS= read -r binary; do
      install_name="$(macos_install_name "$binary")"
      while IFS= read -r dependency; do
        case "$dependency" in
          # otool -L lists a library's own install name first; it is not a dependency.
          "$install_name"|/usr/lib/*|/System/Library/*) ;;
          *) verify_macos_dependency "$binary" "$dependency" ;;
        esac
      done < <(otool -L "$binary" | tail -n +2 | sed 's/^[[:space:]]*//' | cut -d ' ' -f1)
    done < <(find "$prefix/lib" -maxdepth 1 -type f -name '*.dylib' -print)
    if [[ -n "${issuer_file:-}" ]]; then
      otool -L "$(find "$prefix/lib" -maxdepth 1 -type f -name 'libzlink_framework.*dylib' | head -n1)" |
        grep -Fq 'libzlink_udp_issuer.dylib' || {
        echo "libzlink_framework.dylib does not link libzlink_udp_issuer.dylib" >&2; exit 1;
      }
    fi
    ;;
  windows-x64)
    for library in "${libraries[@]}"; do
      binary="$prefix/bin/${library}.dll"
      [[ -f "$binary" ]] || { echo "missing shared library: $binary" >&2; exit 1; }
      exports="$(MSYS2_ARG_CONV_EXCL=/EXPORTS dumpbin /EXPORTS "$(cygpath -w "$binary")" |
        awk '$1 ~ /^[0-9]+$/ && $2 ~ /^[0-9A-Fa-f]+$/ && $3 ~ /^[0-9A-Fa-f]+$/ {print $4}')"
      if [[ "$library" == zlink_framework_locations_etcd ]]; then
        # gRPC's upb generator exposes one internal linkage sentinel from the DLL.
        verify_framework_exports "$library" "$exports" '^\?([^@$ ]|@[^@$ ])*@zlink@@' \
          '^(\?([^@$ ]|@[^@$ ])*@zlink@@.*|upb_GeneratedRegistry_Constructor_force_linkage_dont_copy_me__upb_internal_use_only)$'
        import_library="$prefix/lib/${library}.lib"
        import_exports="$(MSYS2_ARG_CONV_EXCL=/EXPORTS dumpbin /EXPORTS "$(cygpath -w "$import_library")")"
        if grep -Fq 'upb_GeneratedRegistry_Constructor_force_linkage_dont_copy_me__upb_internal_use_only' <<<"$import_exports"; then
          echo "upb internal linkage sentinel found in import library: $import_library" >&2
          exit 1
        fi
      else
        verify_framework_exports "$library" "$exports" '^\?([^@$ ]|@[^@$ ])*@zlink@@'
      fi
    done
    while IFS= read -r binary; do
      while IFS= read -r dependency; do
        dependency_lower="$(tr '[:upper:]' '[:lower:]' <<<"$dependency")"
        case "$dependency_lower" in
          api-ms-win-*|ext-ms-win-*|kernel32.dll|user32.dll|advapi32.dll|ws2_32.dll|mswsock.dll|bcrypt.dll|crypt32.dll|secur32.dll|shell32.dll|ole32.dll|oleaut32.dll|gdi32.dll|ntdll.dll|rpcrt4.dll|shlwapi.dll|normaliz.dll|comdlg32.dll|winmm.dll|dbghelp.dll|version.dll|iphlpapi.dll|qwave.dll|psapi.dll|userenv.dll|wintrust.dll|ncrypt.dll|dnsapi.dll|combase.dll|cfgmgr32.dll|setupapi.dll|msvcp*.dll|vcruntime*.dll|ucrtbase.dll) ;;
          *)
            resolved=0
            while IFS= read -r packaged_dll; do
              if [[ "$(tr '[:upper:]' '[:lower:]' <<<"$(basename "$packaged_dll")")" == "$dependency_lower" ]]; then
                resolved=1
                break
              fi
            done < <(find "$prefix/bin" -maxdepth 1 -type f -iname '*.dll' -print)
            ((resolved)) || {
              echo "unresolved dependency in clean prefix: $(basename "$binary") -> $dependency" >&2
              exit 1
            }
            ;;
        esac
      done < <(MSYS2_ARG_CONV_EXCL=/DEPENDENTS dumpbin /DEPENDENTS "$(cygpath -w "$binary")" |
        sed -n 's/^[[:space:]]*\([^[:space:]]*[.][dD][lL][lL]\)[[:space:]]*$/\1/p')
    done < <(find "$prefix/bin" -maxdepth 1 -type f -iname '*.dll' -print)
    ;;
esac

# The Framework configs' consumer dependencies are exactly zlink, zlink_cpp,
# zlink_udp_issuer, Threads, nlohmann_json, Protobuf and the OpenTelemetry API (plus each
# other). The framework library loads the issuer, which is our own.
# Protobuf is public because the built-in codec takes the application's generated
# messages (common/spec/server/languages/cpp/interfaces/01-common-runtime: the installed
# package exports it). A new entry needs such a clause. No other third-party library the
# shared libraries embed is linked by an exported target.
for config in "$prefix"/lib/cmake/zlink_framework*/*Config.cmake \
    "$prefix"/lib/cmake/zlink_http_client_cpp/*Config.cmake \
    "$prefix"/lib/cmake/zlink_stream_connector_cpp/*Config.cmake; do
  while IFS= read -r dependency; do
    case "$dependency" in
      zlink|zlink_cpp|zlink_udp_issuer|Threads|nlohmann_json|Protobuf|opentelemetry-cpp|zlink_framework_cpp|zlink_http_client_cpp|zlink_stream_connector_cpp) ;;
      *) echo "unexpected consumer dependency $dependency in $(basename "$config")" >&2; exit 1 ;;
    esac
  done < <(sed -n 's/^[[:space:]]*find_dependency(\([^ )]*\).*/\1/p' "$config")
done
embedded_target_pattern='(redis\+\+|hiredis|libuv|lz4|Boost|absl|gRPC)::'
if grep -Eq "$embedded_target_pattern" "$prefix"/lib/cmake/zlink_*/*Targets*.cmake; then
  grep -En "$embedded_target_pattern" "$prefix"/lib/cmake/zlink_*/*Targets*.cmake >&2
  echo "an exported Framework target links an embedded third-party library" >&2
  exit 1
fi

# Public headers require the API target; SDK and exporter targets remain private.
while IFS= read -r target; do
  [[ "$target" == opentelemetry-cpp::api ]] || {
    echo "unexpected exported OpenTelemetry target $target" >&2
    exit 1
  }
done < <(grep -Eoh 'opentelemetry-cpp::[[:alnum:]_.:+-]+' "$prefix"/lib/cmake/zlink_*/*Targets*.cmake)

# CMake reports an undefined target in a link interface, but silently drops one that a shared
# library only loads at run time. Its DLL is then missing beside the consumer's program.
while IFS= read -r target; do
  grep -qhF "add_library($target " "$prefix"/lib/cmake/*/*Targets.cmake || {
    echo "the package names $target as a run-time dependency and does not define it" >&2
    exit 1
  }
done < <(sed -n 's/.*IMPORTED_LINK_DEPENDENT_LIBRARIES[A-Z_]* "\([^"]*\)".*/\1/p' \
  "$prefix"/lib/cmake/*/*Targets*.cmake | tr ';' '\n' | sort -u)

# Exercise consumer-instantiated JSON headers against each installed shared engine.
# The consumer keeps default visibility so TLS ownership is tested across the DSO.
for engine in framework connector; do
  CMAKE_BUILD_PARALLEL_LEVEL="$build_jobs" cmake \
    "-DZLINK_TYPED_JSON_PREFIX_PATH=$prefix" \
    "-DZLINK_TYPED_JSON_BUILD_DIR=$work_dir/typed-json-$engine" \
    "-DZLINK_TYPED_JSON_ENGINE=$engine" \
    "-DZLINK_TYPED_JSON_CXX_COMPILER=$cxx_compiler" \
    -P "$source_dir/tests/Zlink.Framework.PackageTests/typed_json_consumer.cmake"
done

archive="$output_dir/zlink-framework-cpp-$version-$platform.tar.gz"
source_date_epoch="${SOURCE_DATE_EPOCH:-0}"
[[ "$source_date_epoch" =~ ^[0-9]+$ ]] || { echo "SOURCE_DATE_EPOCH must be a non-negative integer" >&2; exit 1; }
tar_command=tar
if [[ "$platform" == macos-arm64 ]]; then
  command -v gtar >/dev/null 2>&1 || { echo "GNU tar (gtar) is required on macOS" >&2; exit 1; }
  tar_command=gtar
fi
"$tar_command" --sort=name --mtime="@$source_date_epoch" --owner=0 --group=0 --numeric-owner \
  -C "$work_dir" -cf - "$(basename "$prefix")" | gzip -n >"$archive"
# The archive must carry exactly one issuer, next to the Core runtime it loads with.
if [[ -n "${issuer_file:-}" ]]; then
  issuer_entries="$("$tar_command" -tzf "$archive" | grep -E '(^|/)(lib)?zlink_udp_issuer[.](so|dll|dylib)$' || true)"
  [[ "$issuer_entries" == "$(basename "$prefix")/$issuer_file" ]] || {
    echo "archive must hold exactly $(basename "$prefix")/$issuer_file, found: ${issuer_entries:-nothing}" >&2
    exit 1
  }
fi
# Build and run applications and the quickstart against the unpacked archive, as a consumer does: in a
# folder of its own, so that a library the program only finds beside itself is missed here. The archive's
# own paths reach 171 characters, and more where an OpenTelemetry header includes another through "..".
# MSVC opens at most 259, so it is unpacked near the top.
archive_verify_dir="$(mktemp -d "$output_dir/.XXXXXX")"
quickstart_pids=()
end_quickstart() {
  ((${#quickstart_pids[@]})) || return 0
  kill "${quickstart_pids[@]}" 2>/dev/null || true
  wait "${quickstart_pids[@]}" 2>/dev/null || true
  quickstart_pids=()
}
trap 'end_quickstart; rm -rf "$work_dir" "$archive_verify_dir" || true' EXIT
archive_prefix="$archive_verify_dir/$(basename "$prefix")"
quickstart_build="$work_dir/quickstart-build"
"$tar_command" -xzf "$archive" -C "$archive_verify_dir"
if [[ "$platform" == macos-arm64 ]]; then
  while IFS= read -r binary; do
    codesign --verify --deep --strict "$binary"
  done < <(find "$archive_prefix/lib" -maxdepth 1 -type f -name '*.dylib' -print)
fi
# Applications of every configuration work, and an unsuitable toolchain gets the reason.
CMAKE_BUILD_PARALLEL_LEVEL="$build_jobs" cmake \
  "-DZLINK_TOOLCHAIN_PREFIX_PATH=$archive_prefix" \
  "-DZLINK_TOOLCHAIN_BUILD_DIR=$work_dir/toolchain" \
  "-DZLINK_TOOLCHAIN_CXX_COMPILER=$cxx_compiler" \
  -P "$source_dir/tests/Zlink.Framework.PackageTests/toolchain_consumer.cmake"

cmake -S "$source_dir/quickstart" -B "$quickstart_build" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_CXX_COMPILER="$cxx_compiler" \
  -DCMAKE_PREFIX_PATH="$archive_prefix"
cmake --build "$quickstart_build" --parallel "$build_jobs"
# Windows also looks for DLLs on PATH, where the build machine has an OpenSSL of its own. The user's
# machine has none, so the programs run with the DLLs that the build copied beside them.
quickstart_path="$PATH"
if [[ "$platform" == windows-x64 ]]; then
  windows_dir="$(cygpath -u "$SYSTEMROOT")"
  quickstart_path="$windows_dir/System32:$windows_dir"
fi
PATH="$quickstart_path" "$quickstart_build/quickstart_server" >"$work_dir/quickstart-server.log" 2>&1 &
quickstart_pids+=($!)
PATH="$quickstart_path" "$quickstart_build/quickstart_client" >"$work_dir/quickstart-client.log" 2>&1 &
quickstart_pids+=($!)
quickstart_ok=0
for _ in $(seq 1 60); do
  # Another program on the port could answer too, so both processes must still be running.
  if [[ "$(curl -sf --max-time 2 http://127.0.0.1:5083/hello/world || true)" == *'"hello, world"'* ]] &&
    kill -0 "${quickstart_pids[0]}" && kill -0 "${quickstart_pids[1]}"; then
    quickstart_ok=1
    break
  fi
  sleep 1
done
end_quickstart
if ((!quickstart_ok)); then
  cat "$work_dir/quickstart-server.log" "$work_dir/quickstart-client.log" >&2
  echo "quickstart failed against the unpacked $platform archive (PATH=$quickstart_path)" >&2
  exit 1
fi
# An application can also add the source archive to its own build, where the library is static. Apple's
# linker rejects some inline definitions that GNU ld folds, so link and run such an application here.
if [[ "$platform" == macos-arm64 ]]; then
  # package-source.py checks the generated wire files with ajv and protoc.
  npm ci --prefix "$source_dir/../../runtime/wire/gen" --ignore-scripts
  PROTOC="$("$python_command" -c 'import json, sys; print(json.load(open(sys.argv[1]))["protoc"])' \
    "$conan_generators/zlink-conan-protobuf.json")" \
    "$python_command" "$script_dir/package-source.py" "$work_dir"
  "$tar_command" -xzf "$work_dir/zlink-framework-cpp-$version.tar.gz" -C "$work_dir"
  static_build="$work_dir/static-consumer-build"
  cmake -S "$source_dir/tests/Zlink.Framework.PackageTests/static_framework_consumer" \
    -B "$static_build" "${configure_args[@]}" \
    -DZLINK_FRAMEWORK_SOURCE_DIR="$work_dir/zlink-framework-cpp-$version"
  cmake --build "$static_build" --parallel "$build_jobs"
  "$static_build/static_framework_consumer"
fi
(
  cd "$output_dir"
  archive_name="$(basename "$archive")"
  sha256_file "$archive_name" >"$archive_name.sha256"
)
echo "$archive"
