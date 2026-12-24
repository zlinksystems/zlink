#!/usr/bin/env bash
# Stages build/Release/zlink.node of this host and the release Core runtime it loads into
# prebuilds/<platform>-<arch>, with the Core provenance, and prints <platform>-<arch>.
# Usage: stage_prebuild.sh <core-prefix>   (a prefix from scripts/local-package/core/fetch-release.sh)
set -euo pipefail

core_prefix="${1:?usage: stage_prebuild.sh <core-prefix>}"
cd "$(dirname "${BASH_SOURCE[0]}")/.."

platform="$(node -p 'process.platform + "-" + process.arch')"
case "${platform}" in
  linux-*) runtime=("${core_prefix}/lib/libzlink.so.0") ;;
  # libzlink finds its two OpenSSL libraries next to itself (@loader_path).
  darwin-*) runtime=("${core_prefix}"/lib/{libzlink.0,libssl.3,libcrypto.3}.dylib) ;;
  win32-*) runtime=("${core_prefix}"/bin/*.dll) ;;
  *) echo "Unsupported Node platform: ${platform}" >&2; exit 2 ;;
esac

mkdir -p "prebuilds/${platform}" provenance
# -L: npm pack leaves out symbolic links.
cp -L build/Release/zlink.node "${runtime[@]}" "prebuilds/${platform}/"
cp "${core_prefix}/share/zlink/core-package-provenance.json" provenance/
printf '%s\n' "${platform}"
