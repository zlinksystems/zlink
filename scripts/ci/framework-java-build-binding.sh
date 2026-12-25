#!/usr/bin/env bash
# Usage: framework-java-build-binding.sh <platform>|all <local package root in the repository>
set -euo pipefail
core_prefix="$(bash scripts/ci/java-core-prefixes.sh "${1}")"
ZLINK_LOCAL_PACKAGE_ROOT="${GITHUB_WORKSPACE}/${2}" \
  bash scripts/local-package/java/build-wsl.sh \
    --core-prefix "${core_prefix}"
