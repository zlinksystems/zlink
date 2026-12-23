#!/usr/bin/env bash
set -euo pipefail
core_version="$(sed -n 's/^LIBZLINK_VERSION=//p' VERSION)"
core_prefix="$(bash scripts/local-package/core/fetch-release.sh \
  --version "${core_version}" \
  --platform "${1}" \
  --cache-dir "${ZLINK_CORE_CACHE_DIR:-${RUNNER_TEMP}/zlink-core-release}")"
ZLINK_LOCAL_PACKAGE_ROOT="${GITHUB_WORKSPACE}/${2}" \
  bash scripts/local-package/java/build-wsl.sh \
    --core-prefix "${core_prefix}"
# The JAR has a Core only for x64 (#794). Elsewhere the tests load the released one, as on Windows.
case "${1}" in
  linux-arm64) library="${core_prefix}/lib/libzlink.so" ;;
  macos-arm64) library="${core_prefix}/lib/libzlink.dylib" ;;
  *) exit 0 ;;
esac
[[ -f "${library}" ]] || { echo "Core library is missing: ${library}" >&2; exit 1; }
echo "ZLINK_LIBRARY_PATH=${library}" >> "${GITHUB_ENV}"
