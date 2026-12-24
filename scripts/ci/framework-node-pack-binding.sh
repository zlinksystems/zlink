#!/usr/bin/env bash
set -eo pipefail
prefix="${CORE_PREFIX}"
if [ "${RUNNER_OS}" = "Windows" ]; then
  prefix=$(cygpath -u "${prefix}")
  # node-gyp unpacks the 2,700 Node header files in TEMP first; the workspace drive is faster than C:.
  TEMP=$(cygpath -w "${RUNNER_TEMP}")
  export TEMP TMP="${TEMP}"
fi
mkdir -p .artifacts/wsl/npm
(
  cd bindings/node
  npm ci --ignore-scripts --no-audit --no-fund
  npm run build
  npm rebuild --foreground-scripts
  bash scripts/stage_prebuild.sh "${prefix}"
  # Without --ignore-scripts npm pack runs the package's prepare script, which builds dist again.
  npm pack --silent --ignore-scripts --pack-destination ../../.artifacts/wsl/npm
)
