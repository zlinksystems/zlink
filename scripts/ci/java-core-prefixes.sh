#!/usr/bin/env bash
# Fetches the Core release of one platform or of all release platforms and prints the prefixes, joined
# with ":" as ZLINK_CORE_PACKAGE_PREFIX of bindings/java/build.gradle takes them.
# Usage: java-core-prefixes.sh <platform>|all
set -euo pipefail
platforms="${1:?usage: java-core-prefixes.sh <platform>|all}"
if [ "${platforms}" = all ]; then
  platforms="$(python3 -c 'import json, sys; print("\n".join(e["platform"] for e in json.load(open(sys.argv[1]))["include"]))' \
    framework/languages/cpp/packaging/prebuilt-platforms.json)"
fi
prefixes=""
for platform in ${platforms}; do
  prefix="$(bash scripts/local-package/core/fetch-release.sh --platform "${platform}" \
    --cache-dir "${ZLINK_CORE_CACHE_DIR:-${RUNNER_TEMP}/zlink-core-release}")"
  prefixes="${prefixes:+${prefixes}:}${prefix}"
done
printf '%s\n' "${prefixes}"
