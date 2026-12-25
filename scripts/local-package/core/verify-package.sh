#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"
prefix=""
allow_version_mismatch=0
skip_consumer=0

macos_rpaths() {
  awk '
    $1 == "cmd" && $2 == "LC_RPATH" {
      if (getline <= 0 || $1 != "cmdsize") exit 2
      if (getline <= 0 || $1 != "path") exit 2
      rpath = $0
      sub(/^[[:space:]]*path[[:space:]]+/, "", rpath)
      sub(/[[:space:]]+\(offset [0-9]+\)$/, "", rpath)
      print rpath
    }
  '
}

verify_relative_macos_rpaths() {
  local binary=$1 rpath
  while IFS= read -r rpath; do
    [[ -n "$rpath" ]] || continue
    case "$rpath" in
      @loader_path|@loader_path/*|@executable_path|@executable_path/*) ;;
      *)
        echo "non-relocatable macOS LC_RPATH in $binary: $rpath" >&2
        return 1
        ;;
    esac
  done
}

test_macos_rpath_parser() {
  local good_fixture bad_fixture
  good_fixture=$'Load command 11\n          cmd LC_RPATH\n      cmdsize 48\n         path @loader_path (offset 12)\n'
  bad_fixture=$'Load command 11\n          cmd LC_RPATH\n      cmdsize 96\n         path /Users/runner/work/zlink/zlink/core/build/macos-arm64/install/lib (offset 12)\n'

  verify_relative_macos_rpaths fixture.dylib \
    < <(printf '%s' "$good_fixture" | macos_rpaths) || return 1
  if verify_relative_macos_rpaths fixture.dylib \
      < <(printf '%s' "$bad_fixture" | macos_rpaths) 2>/dev/null; then
    echo "macOS LC_RPATH parser accepted an absolute fixture" >&2
    return 1
  fi
  echo "macOS LC_RPATH parser fixture verified"
}

usage() {
  cat <<'EOF'
Usage: verify-package.sh --prefix ABSOLUTE_DIR [--allow-version-mismatch] [--skip-consumer]
       verify-package.sh --test-macos-rpath-parser

Checks the installed Core package version, public headers, exact runtime,
runtime ABI identity, and a clean C consumer. Linux verifies the SONAME and
provenance; macOS verifies the complete @loader_path closure and signatures.
--skip-consumer leaves out the C consumer on Linux, for a package of another
architecture.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --prefix) prefix="${2:-}"; shift 2 ;;
    --allow-version-mismatch) allow_version_mismatch=1; shift ;;
    --skip-consumer) skip_consumer=1; shift ;;
    --test-macos-rpath-parser) test_macos_rpath_parser; exit $? ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ "$prefix" = /* ]] || { echo "--prefix must be absolute" >&2; exit 2; }
[[ -d "$prefix" ]] || { echo "Core prefix does not exist: $prefix" >&2; exit 1; }
prefix="$(cd "$prefix" && pwd -P)"

if [[ "$(uname -s)" == Darwin ]]; then
  core_version="$(sed -n 's/^LIBZLINK_VERSION=//p' "$repo_root/VERSION")"
  runtime="$prefix/lib/libzlink.$core_version.dylib"
  [[ -f "$runtime" ]] || { echo "exact Core runtime is missing: $runtime" >&2; exit 1; }
  [[ -f "$prefix/include/zlink.h" ]] || { echo "Core public header is missing" >&2; exit 1; }

  while IFS= read -r binary; do
    install_name="$(otool -D "$binary" | tail -n +2 | head -n1)"
    # A program links our libraries and finds them through its rpath. The OpenSSL libraries are
    # only loaded by libzlink, from its own folder.
    case "$(basename "$binary"):$install_name" in
      libzlink*:@rpath/*|libssl.*:@loader_path/*|libcrypto.*:@loader_path/*) ;;
      libzlink_udp_client.*:@loader_path/*) ;; # Core releases before 1.34.0
      *)
        echo "wrong install name in $binary: $install_name (@rpath/ for zlink libraries, @loader_path/ for OpenSSL)" >&2
        exit 1
        ;;
    esac
    rpaths="$(otool -l "$binary" | macos_rpaths)"
    verify_relative_macos_rpaths "$binary" <<< "$rpaths"
    while IFS= read -r dependency; do
      # otool -L lists a dylib's own install name first; it is not a dependency.
      [[ "$dependency" == "$install_name" ]] && continue
      case "$dependency" in
        /usr/lib/*|/System/Library/*) ;;
        @loader_path/*)
          resolved="$prefix/lib/${dependency#@loader_path/}"
          [[ -e "$resolved" ]] || {
            echo "unresolved macOS runtime dependency in $binary: $dependency" >&2
            exit 1
          }
          ;;
        *)
          echo "non-relocatable macOS runtime dependency in $binary: $dependency" >&2
          exit 1
          ;;
      esac
    done < <(otool -L "$binary" | tail -n +2 | sed 's/^[[:space:]]*//' | cut -d' ' -f1)
    codesign --verify --deep --strict "$binary"
  done < <(find "$prefix/lib" -type f -name '*.dylib' -print)

  consumer_dir="$(mktemp -d "$prefix/.verify.XXXXXXXX")"
  trap 'rm -rf "$consumer_dir"' EXIT
  cat >"$consumer_dir/main.c" <<'EOF'
#include <stdio.h>
#include <zlink.h>

int main(void) {
  int major = 0;
  int minor = 0;
  int patch = 0;
  zlink_version(&major, &minor, &patch);
  printf("%d.%d.%d\n", major, minor, patch);
  return 0;
}
EOF
  cc -std=c11 -I"$prefix/include" "$consumer_dir/main.c" \
    -L"$prefix/lib" -Wl,-rpath,@executable_path/../lib -lzlink \
    -o "$consumer_dir/consumer"
  [[ "$("$consumer_dir/consumer")" = "$core_version" ]] || {
    echo "Core clean consumer reported an unexpected version" >&2
    exit 1
  }
  echo "Core macOS package verified: version=$core_version abi=0 prefix=$prefix"
  exit 0
fi

manifest="$prefix/share/zlink/core-package-provenance.json"
[[ -f "$manifest" ]] || { echo "Core provenance is missing: $manifest" >&2; exit 1; }

readarray -t metadata < <(node - "$prefix" "$manifest" <<'NODE'
const fs = require('node:fs');
const path = require('node:path');
const [prefix, manifestPath] = process.argv.slice(2);
const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
const fail = message => { console.error(message); process.exit(1); };
if (manifest.schema !== 1 || manifest.package !== 'zlink-core') {
  fail('invalid Core package provenance identity');
}
if (!/^\d+\.\d+\.\d+$/.test(manifest.version ?? '')) {
  fail('Core package version must be MAJOR.MINOR.PATCH');
}
if (Number(manifest.abiMajor) !== 0) fail('Core ABI major must be 0');
const runtime = path.join(prefix, 'lib', `libzlink.so.${manifest.version}`);
if (!fs.existsSync(runtime)) fail(`exact Core runtime is missing: ${runtime}`);
const runtimeRecord = (manifest.files ?? []).find(
  record => record.path === `lib/libzlink.so.${manifest.version}`
);
if (!runtimeRecord || !/^[0-9a-f]{64}$/.test(runtimeRecord.sha256 ?? '')) {
  fail('exact Core runtime is absent from provenance');
}
const actualSha = require('node:crypto').createHash('sha256')
  .update(fs.readFileSync(runtime)).digest('hex');
if (actualSha !== runtimeRecord.sha256) fail('Core runtime SHA-256 mismatch');
if (fs.realpathSync(path.join(prefix, 'lib', 'libzlink.so.0'))
    !== fs.realpathSync(runtime)) {
  fail('libzlink.so.0 does not resolve to the exact Core runtime');
}
if (fs.realpathSync(path.join(prefix, 'lib', 'libzlink.so'))
    !== fs.realpathSync(runtime)) {
  fail('libzlink.so does not resolve to the exact Core runtime');
}
if (!fs.existsSync(path.join(prefix, 'include', 'zlink.h'))) {
  fail('Core public header is missing');
}
console.log(manifest.version);
console.log(runtime);
console.log(runtimeRecord.sha256);
NODE
)

core_version="${metadata[0]}"
runtime="${metadata[1]}"
runtime_sha="${metadata[2]}"
[[ "$core_version" = "$(sed -n 's/^LIBZLINK_VERSION=//p' "$repo_root/VERSION")" \
   || "$allow_version_mismatch" -eq 1 ]] || {
  echo "Installed Core version does not match repository VERSION" >&2
  exit 1
}
[[ "$(readelf -d "$runtime" | sed -n 's/.*SONAME.*\[\(.*\)\].*/\1/p')" = "libzlink.so.0" ]] || {
  echo "Core runtime SONAME is not libzlink.so.0" >&2
  exit 1
}

if [[ "$skip_consumer" -eq 0 ]]; then
  consumer_dir="$(mktemp -d)"
  cleanup() { rm -rf "$consumer_dir"; }
  trap cleanup EXIT
  cat >"$consumer_dir/main.c" <<'EOF'
#include <stdio.h>
#include <zlink.h>

int main(void) {
  int major = 0;
  int minor = 0;
  int patch = 0;
  zlink_version(&major, &minor, &patch);
  printf("%d.%d.%d\n", major, minor, patch);
  return 0;
}
EOF
  cc -std=c11 -I"$prefix/include" "$consumer_dir/main.c" \
    -L"$prefix/lib" -Wl,-rpath,"$prefix/lib" -lzlink \
    -o "$consumer_dir/consumer"
  [[ "$("$consumer_dir/consumer")" = "$core_version" ]] || {
    echo "Core clean consumer reported an unexpected version" >&2
    exit 1
  }
fi
[[ "$(sha256sum "$runtime" | awk '{print $1}')" = "$runtime_sha" ]] || {
  echo "Core runtime changed after provenance validation" >&2
  exit 1
}

echo "Core package verified: version=$core_version abi=0 prefix=$prefix"
