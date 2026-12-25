#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(git -C "$script_dir" rev-parse --show-toplevel)"
python3 "$repo_root/scripts/local-package/sync-version.py" --check >/dev/null
artifact_root="${ZLINK_LOCAL_PACKAGE_ROOT:-$repo_root/.artifacts/wsl}"
bindings_dir="$repo_root/bindings/node"
core_prefix="${ZLINK_CORE_PACKAGE_PREFIX:-}"

usage() {
  cat <<'EOF'
Usage: build-wsl.sh [--core-prefix ABSOLUTE_DIR]

Builds and packs @zlink-systems/zlink@<bindings/node/VERSION> with the Core
<VERSION> native runtime. The native ABI SONAME is libzlink.so.0.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --core-prefix) core_prefix="${2:-}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ "$core_prefix" = /* ]] || { echo "--core-prefix must be absolute" >&2; exit 2; }
core_prefix="$(readlink -f "$core_prefix")"
export ZLINK_CORE_INSTALL_PREFIX="$core_prefix"
core_version="$(sed -n 's/^LIBZLINK_VERSION=//p' "$repo_root/VERSION")"
binding_version="$(sed -n 's/^ZLINK_BINDING_VERSION=//p' "$repo_root/bindings/node/VERSION")"
package_version="$(node -p "require('$bindings_dir/package.json').version")"
[[ "$package_version" = "$binding_version" ]] || {
  echo "Node package version $package_version does not match $binding_version" >&2
  exit 1
}

mkdir -p "$artifact_root/npm"
(
  cd "$bindings_dir"
  node -e "const fs=require('node:fs'); for (const target of ['prebuilds','provenance']) fs.rmSync(target,{recursive:true,force:true})"
  ZLINK_SKIP_NATIVE_INSTALL=1 npm ci
  npm run build
  npm run rebuild-native
  platform="$(bash scripts/stage_prebuild.sh "$core_prefix")"
  ZLINK_CORE_VERSION="$core_version" npm run verify:prebuilds -- "$platform"
  npm pack --pack-destination "$artifact_root/npm"
)

package="$artifact_root/npm/zlink-systems-zlink-$binding_version.tgz"
[[ -f "$package" ]] || { echo "Node package is missing: $package" >&2; exit 1; }
echo "Node local package: $package"
