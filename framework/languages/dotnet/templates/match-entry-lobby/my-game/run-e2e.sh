#!/usr/bin/env bash
set -euo pipefail
umask 077
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
. "$ROOT/scripts/run-helpers.sh"
scenario_run=true
no_build=false
build_only=false
arguments=()
for argument in "$@"; do
  case "$argument" in
    --local) ;;
    --no-build) no_build=true ;;
    --build-only) build_only=true ;;
    --check-structure|--check-domain|--mode) scenario_run=false; arguments+=("$argument") ;;
    *) arguments+=("$argument") ;;
  esac
done
mkdir -p "$ROOT/.logs"
if ! $build_only && ! $no_build && $scenario_run && server_running; then
  echo 'Using the running server (.logs/server.json)'
  exec dotnet "$runner" --root "$ROOT" --attach "${arguments[@]}"
fi
if ! $no_build; then
  build_local
fi
$build_only && exit 0
exec dotnet "$runner" --root "$ROOT" "${arguments[@]}"
