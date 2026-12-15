#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(git -C "$script_dir" rev-parse --show-toplevel)"
# Git Bash on Windows reports D:/... paths; tar treats "D:" as a remote host.
if command -v cygpath >/dev/null 2>&1; then
  repo_root="$(cygpath -u "$repo_root")"
fi
repo_version="$(sed -n 's/^LIBZLINK_VERSION=//p' "$repo_root/VERSION")"
version="${ZLINK_CORE_RELEASE_VERSION:-$repo_version}"
cache_root="${ZLINK_CORE_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/zlink/core}"
platform="${ZLINK_CORE_RELEASE_PLATFORM:-}"
force=0
allow_version_mismatch=0
client_runtime=0

usage() {
  cat <<'EOF'
Usage: fetch-release.sh [--version VERSION] [--platform PLATFORM]
                        [--cache-dir ABSOLUTE_DIR] [--force]
                        [--allow-version-mismatch] [--client-runtime]

Downloads a tagged Core release, verifies its release provenance and platform
checksums, and materializes a standard Core install prefix. The final prefix
is printed to stdout.

Supported platforms: linux-x64, linux-arm64, macos-arm64, windows-x64.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) version="${2:-}"; shift 2 ;;
    --platform) platform="${2:-}"; shift 2 ;;
    --cache-dir) cache_root="${2:-}"; shift 2 ;;
    --force) force=1; shift ;;
    --allow-version-mismatch) allow_version_mismatch=1; shift ;;
    --client-runtime) client_runtime=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
  echo "Core release version must be MAJOR.MINOR.PATCH: ${version:-<missing>}" >&2
  exit 2
}
[[ "$version" = "$repo_version" || "$allow_version_mismatch" -eq 1 ]] || {
  echo "Core release version $version must match repository VERSION $repo_version" >&2
  exit 2
}

if [[ -z "$platform" ]]; then
  case "$(uname -s)" in
    Linux*)
      case "$(uname -m)" in
        x86_64|amd64) platform="linux-x64" ;;
        aarch64|arm64) platform="linux-arm64" ;;
        *) echo "Unsupported Linux architecture: $(uname -m)" >&2; exit 2 ;;
      esac
      ;;
    Darwin*)
      case "$(uname -m)" in
        x86_64|amd64) platform="macos-x64" ;;
        arm64|aarch64) platform="macos-arm64" ;;
        *) echo "Unsupported macOS architecture: $(uname -m)" >&2; exit 2 ;;
      esac
      ;;
    MINGW*|MSYS*|CYGWIN*)
      case "$(uname -m)" in
        x86_64|amd64) platform="windows-x64" ;;
        *) echo "Unsupported Windows architecture: $(uname -m)" >&2; exit 2 ;;
      esac
      ;;
    *) echo "Unsupported operating system: $(uname -s)" >&2; exit 2 ;;
  esac
fi

case "$platform" in
  linux-x64|linux-arm64|macos-arm64|windows-x64) ;;
  *) echo "Unsupported Core release platform: $platform" >&2; exit 2 ;;
esac

if [[ "$cache_root" != /* ]]; then
  cache_root="$repo_root/$cache_root"
fi
# GNU realpath -m is not available on macOS; Node is already required.
normalize_path() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -u "$(realpath -m "$1")"
  elif realpath -m / >/dev/null 2>&1; then
    realpath -m "$1"
  else
    node -e 'console.log(require("node:path").resolve(process.argv[1]))' "$1"
  fi
}
sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}
cache_root="$(normalize_path "$cache_root")"
prefix="$cache_root/release/$version/$platform"
if [[ "$client_runtime" -eq 1 ]]; then
  [[ "$platform" == linux-x64 ]] || { echo "Client runtime selection requires linux-x64" >&2; exit 2; }
  prefix+="-client"
fi
case "$prefix" in
  "$cache_root"/*) ;;
  *) echo "Core release prefix escaped cache root: $prefix" >&2; exit 2 ;;
esac

release_tag="core/v${version}"
release_checksums_name="release-checksums.txt"
command -v node >/dev/null 2>&1 || {
  echo "node is required to read and write Core release provenance" >&2
  exit 1
}

# Only immutable entries are returned. Legacy mutable prefixes are not reused.
for candidate in "$prefix"/*; do
  [[ "$force" -eq 0 ]] || break
  manifest="$candidate/share/zlink/core-package-provenance.json"
  [[ -f "$manifest" ]] || continue
  # Prints the recorded checksums digest only for a clean release package of this version.
  manifest_checksums_sha="$(node -e '
const [path, version, tag] = process.argv.slice(1);
try {
  const m = JSON.parse(require("fs").readFileSync(path, "utf8"));
  const sha = m.release && m.release.checksumsSha256;
  if (m.version === version && m.package === "zlink-core" &&
      m.source && m.source.dirty === false && m.release.tag === tag &&
      /^[0-9a-f]{64}$/.test(sha)) process.stdout.write(sha);
} catch {}
' "$manifest" "$version" "$release_tag")"
  release_checksums="$candidate/share/zlink/$release_checksums_name"
  if [[ -n "$manifest_checksums_sha" && -f "$release_checksums" &&
        "$(sha256_of "$release_checksums")" = "$manifest_checksums_sha" ]]; then
    printf '%s\n' "$candidate"
    exit 0
  fi
done

command -v curl >/dev/null 2>&1 || {
  echo "curl is required to download the Core release" >&2
  exit 1
}
command -v sha256sum >/dev/null 2>&1 || command -v shasum >/dev/null 2>&1 || {
  echo "sha256sum or shasum is required to verify the Core release" >&2
  exit 1
}
release_base="https://github.com/zlinksystems/zlink/releases/download/${release_tag}"
binary_name="libzlink-${platform}"
if [[ "$platform" == windows-* ]]; then
  binary_archive_name="${binary_name}.zip"
else
  binary_archive_name="${binary_name}.tar.gz"
fi

mkdir -p "$(dirname "$prefix")"
work="$(mktemp -d "$(dirname "$prefix")/.download.XXXXXX")"
cleanup() {
  rm -rf "$work"
}
trap cleanup EXIT

# The public release URLs can answer 5xx for an hour; the authenticated API
# (gh) stays up, so use it first when a token is available and fall back to
# the public URL with a long backoff.
curl_retry_args=(--retry 6 --retry-delay "${ZLINK_CORE_DOWNLOAD_RETRY_DELAY:-10}" --retry-max-time 300)
if curl --help all 2>/dev/null | grep -q -- --retry-all-errors; then
  curl_retry_args+=(--retry-all-errors)
fi

download() {
  local url="$1"
  local output="$2"
  if [[ -n "${GH_TOKEN:-}" ]] && command -v gh >/dev/null 2>&1; then
    echo "Downloading ${url##*/} with gh from ${release_tag}" >&2
    if gh release download "$release_tag" -R zlinksystems/zlink -p "${url##*/}" -O "$output" --clobber >&2; then
      return 0
    fi
    echo "gh release download failed; falling back to ${url}" >&2
  fi
  echo "Downloading ${url}" >&2
  curl -fsSL "${curl_retry_args[@]}" "$url" -o "$output"
}

binary_archive="$work/$binary_archive_name"
source_archive="$work/zlink-${version}-source.tar.gz"
checksums="$work/checksums.txt"
release_provenance="$work/release-provenance.txt"
download "$release_base/$binary_archive_name" "$binary_archive"
download "$release_base/zlink-${version}-source.tar.gz" "$source_archive"
download "$release_base/checksums.txt" "$checksums"
download "$release_base/release-provenance.txt" "$release_provenance"

read_release_value() {
  local key="$1"
  sed -n "s/^${key}=//p" "$release_provenance" | head -n1
}

[[ "$(read_release_value tag)" = "$release_tag" ]] || {
  echo "Release provenance tag does not match: $release_tag" >&2
  exit 1
}
[[ "$(read_release_value runtime_version)" = "$version" ]] || {
  echo "Release provenance version does not match: $version" >&2
  exit 1
}
expected_checksums_sha="$(read_release_value checksums_sha256)"
actual_checksums_sha="$(sha256_of "$checksums")"
[[ "$actual_checksums_sha" = "$expected_checksums_sha" ]] || {
  echo "Release checksums.txt SHA-256 mismatch" >&2
  exit 1
}
expected_source_sha="$(read_release_value source_archive_sha256)"
actual_source_sha="$(sha256_of "$source_archive")"
[[ "$actual_source_sha" = "$expected_source_sha" ]] || {
  echo "Release source archive SHA-256 mismatch" >&2
  exit 1
}

binary_root="$work/binary"
mkdir -p "$binary_root"
if [[ "$binary_archive_name" == *.zip ]]; then
  if command -v unzip >/dev/null 2>&1; then
    unzip -q "$binary_archive" -d "$binary_root"
  elif command -v 7z >/dev/null 2>&1; then
    7z x -y -o"$binary_root" "$binary_archive" >/dev/null
  else
    echo "unzip or 7z is required to extract the Windows Core release" >&2
    exit 1
  fi
else
  tar -xzf "$binary_archive" -C "$binary_root"
fi

binary_prefix="$binary_root/$binary_name"
[[ -d "$binary_prefix" ]] || {
  echo "Core release archive has an unexpected root: $binary_name" >&2
  exit 1
}
grep "  \./${binary_name}/" "$checksums" >"$work/platform-checksums.txt" || {
  echo "Core release checksums do not contain platform $platform" >&2
  exit 1
}
(
  cd "$binary_root"
  if command -v sha256sum >/dev/null 2>&1; then sha256sum -c "$work/platform-checksums.txt" >&2; else shasum -a 256 -c "$work/platform-checksums.txt" >&2; fi
)

source_root="$work/source"
mkdir -p "$source_root"
tar -xzf "$source_archive" -C "$source_root"
[[ -d "$source_root/core/include" ]] || {
  echo "Core source archive does not contain core/include" >&2
  exit 1
}

stage="$work/prefix"
mkdir -p "$stage/include" "$stage/share/zlink"
cp -a "$source_root/core/include/." "$stage/include/"
cp -a "$binary_prefix/include/." "$stage/include/"
cp "$checksums" "$stage/share/zlink/$release_checksums_name"
cp "$release_provenance" "$stage/share/zlink/release-provenance.txt"

case "$platform" in
  linux-*)
    runtime="$binary_prefix/libzlink.so"
    if [[ "$client_runtime" -eq 1 ]]; then
      client="$binary_prefix/share/zlink/client/libzlink.so"
      if [[ -f "$client" ]]; then
        grep -Fq "  ./$binary_name/share/zlink/client/libzlink.so" "$work/platform-checksums.txt" || {
          echo "Missing release checksum for $client" >&2
          exit 1
        }
        runtime="$client"
      fi
      # Older releases ship one runtime. Verify it is safe to use for the client.
      symbols=$(LC_ALL=C nm "$runtime")
      dependencies=$(LC_ALL=C readelf -d "$runtime")
      if grep -Eq 'MsQuic(OpenVersion|Close)|quic_listener' <<< "$symbols" ||
          grep -Eq 'NEEDED.*\[lib(msquic|zlinkquic)\.so([.]|\])' <<< "$dependencies"; then
        echo "Client Core must exclude the QUIC server: $runtime" >&2
        exit 1
      fi
    fi
    [[ -f "$runtime" ]] || { echo "Linux Core runtime is missing: $runtime" >&2; exit 1; }
    mkdir -p "$stage/lib"
    install -m 0755 "$runtime" "$stage/lib/libzlink.so.$version"
    ln -s "libzlink.so.$version" "$stage/lib/libzlink.so.0"
    ln -s "libzlink.so.0" "$stage/lib/libzlink.so"
    runtime_path="lib/libzlink.so.$version"
    runtime_soname="libzlink.so.0"
    ;;
  macos-*)
    runtime="$binary_prefix/lib/libzlink.dylib"
    [[ -f "$runtime" ]] || { echo "macOS Core runtime is missing: $runtime" >&2; exit 1; }
    mkdir -p "$stage/lib"
    # The exported zlinkTargets.cmake names the fully-versioned dylib. Keep
    # the release archive's dylib directory as one runtime closure so the
    # versioned names, symlinks, and any non-system dependencies agree.
    cp -a "$binary_prefix/lib/." "$stage/lib/"
    runtime_path="lib/libzlink.dylib"
    runtime_soname=""
    ;;
  windows-*)
    [[ -f "$binary_prefix/bin/zlink.dll" ]] || {
      echo "Windows Core runtime is missing: $binary_prefix/bin/zlink.dll" >&2
      exit 1
    }
    mkdir -p "$stage/bin" "$stage/lib"
    cp -a "$binary_prefix/bin/." "$stage/bin/"
    cp -a "$binary_prefix/lib/." "$stage/lib/"
    runtime_path="bin/zlink.dll"
    runtime_soname=""
    ;;
esac

# Core >= #397 archives ship a real `make install` CMake package
# (lib/cmake/zlink/*.cmake) plus the static archive, on every platform.
# Copy it as-is instead of re-deriving a shared-only config by hand. Older
# archives (pre-#397, e.g. core/v1.1.0) have neither; the node step below
# falls back to synthesizing a minimal shared-only config for those, as it
# always has. Platforms that staged the archive's whole lib/ tree above
# already have whatever CMake package and static library it carries; redoing
# the copy here would nest lib/cmake/zlink inside itself.
has_archive_config=0
if [[ "$client_runtime" -eq 0 && -f "$binary_prefix/lib/cmake/zlink/zlinkConfig.cmake" ]]; then
  has_archive_config=1
  if [[ ! -f "$stage/lib/cmake/zlink/zlinkConfig.cmake" ]]; then
    mkdir -p "$stage/lib/cmake"
    cp -a "$binary_prefix/lib/cmake/zlink" "$stage/lib/cmake/zlink"
    for static_lib in "$binary_prefix"/lib/libzlink.a "$binary_prefix"/lib/libzlink*.lib; do
      [[ -f "$static_lib" ]] || continue
      mkdir -p "$stage/lib"
      cp -a "$static_lib" "$stage/lib/"
    done
  fi
fi

PREFIX="$stage" VERSION="$version" PLATFORM="$platform" \
  SOURCE_SHA="$(read_release_value source_sha)" TAG="$release_tag" \
  CHECKSUMS_SHA="$actual_checksums_sha" RUNTIME_PATH="$runtime_path" \
  RUNTIME_SONAME="$runtime_soname" HAS_ARCHIVE_CONFIG="$has_archive_config" \
  node <<'NODE'
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

const root = process.env.PREFIX;
const version = process.env.VERSION;
const runtimePath = process.env.RUNTIME_PATH;
const files = [];

if (process.env.PLATFORM.startsWith('linux-') && process.env.HAS_ARCHIVE_CONFIG !== '1') {
  console.error(
    `Synthesizing a shared-only zlinkConfig.cmake for Core ${version}/${process.env.PLATFORM}.`
  );
  const cmakeDir = path.join(root, 'lib', 'cmake', 'zlink');
  fs.mkdirSync(cmakeDir, {recursive: true});
  fs.writeFileSync(path.join(cmakeDir, 'zlinkConfig.cmake'), `\
# Materialized by scripts/local-package/core/fetch-release.sh.
get_filename_component(_zlink_prefix "\${CMAKE_CURRENT_LIST_DIR}/../../.." ABSOLUTE)
if(NOT TARGET libzlink)
  add_library(libzlink SHARED IMPORTED)
  set_target_properties(libzlink PROPERTIES
    IMPORTED_LOCATION "\${_zlink_prefix}/${runtimePath}"
    INTERFACE_INCLUDE_DIRECTORIES "\${_zlink_prefix}/include")
endif()
set(zlink_INCLUDE_DIR "\${_zlink_prefix}/include")
set(zlink_LIBRARY "\${_zlink_prefix}/${runtimePath}")
set(zlink_FOUND TRUE)
unset(_zlink_prefix)
`);
  fs.writeFileSync(path.join(cmakeDir, 'zlinkConfigVersion.cmake'), `\
set(PACKAGE_VERSION "${version}")
if(PACKAGE_VERSION VERSION_LESS PACKAGE_FIND_VERSION)
  set(PACKAGE_VERSION_COMPATIBLE FALSE)
else()
  set(PACKAGE_VERSION_COMPATIBLE TRUE)
  if(PACKAGE_FIND_VERSION STREQUAL PACKAGE_VERSION)
    set(PACKAGE_VERSION_EXACT TRUE)
  endif()
endif()
`);
}

function walk(directory) {
  for (const entry of fs.readdirSync(directory, {withFileTypes: true})) {
    const full = path.join(directory, entry.name);
    if (entry.isDirectory()) walk(full);
    else if (entry.isFile()) {
      files.push({
        path: path.relative(root, full).split(path.sep).join('/'),
        sha256: crypto.createHash('sha256').update(fs.readFileSync(full)).digest('hex'),
      });
    }
  }
}

walk(root);
files.sort((a, b) => a.path.localeCompare(b.path, 'en'));
const runtime = path.join(root, runtimePath);
const manifest = {
  schema: 1,
  package: 'zlink-core',
  version,
  abiMajor: 0,
  runtime: {
    path: runtimePath,
    sha256: crypto.createHash('sha256').update(fs.readFileSync(runtime)).digest('hex'),
    soname: process.env.RUNTIME_SONAME || null,
  },
  source: {revision: process.env.SOURCE_SHA, dirty: false},
  release: {tag: process.env.TAG, checksumsSha256: process.env.CHECKSUMS_SHA},
  files,
};
fs.mkdirSync(path.join(root, 'share', 'zlink'), {recursive: true});
fs.writeFileSync(
  path.join(root, 'share', 'zlink', 'core-package-provenance.json'),
  `${JSON.stringify(manifest, null, 2)}\n`,
);
NODE

if [[ "$platform" == linux-* ]]; then
  verify_args=(--prefix "$stage")
  if [[ "$allow_version_mismatch" -eq 1 ]]; then
    verify_args+=(--allow-version-mismatch)
  fi
  PREFIX="$stage" bash "$script_dir/verify-package.sh" "${verify_args[@]}" >/dev/null
fi

prefix="$(node "$script_dir/publish-prefix.cjs" "$stage" "$prefix")"
echo "Core release installed: version=$version platform=$platform prefix=$prefix" >&2
printf '%s\n' "$prefix"
