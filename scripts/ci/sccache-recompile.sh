#!/usr/bin/env bash
# sccache-recompile.sh start|check: a release compiles everything again. sccache keeps an old result
# when a new header hides another of the same name, and a self-hosted machine keeps results on its disk.
#   start  later steps of this job compile every file and store the new result
#   check  fails when a cached result was used since start
set -euo pipefail
case "${1:-}" in
  start)
    sccache --zero-stats
    echo "SCCACHE_RECACHE=1" >> "${GITHUB_ENV}"
    ;;
  check)
    stats="$(sccache --show-stats)"
    grep -E '^(Compile requests executed|Cache hits) ' <<< "${stats}"
    grep -qE '^Compile requests executed +[1-9]' <<< "${stats}"
    grep -qE '^Cache hits +0$' <<< "${stats}"
    ;;
  *) echo "Usage: $0 start|check" >&2; exit 2 ;;
esac
