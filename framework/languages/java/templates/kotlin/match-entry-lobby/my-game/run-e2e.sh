#!/usr/bin/env bash
set -euo pipefail
umask 077
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
no_build=false
build_only=false
check_only=false
check_domain=false
multi=false
arguments=()
for argument in "$@"; do
  case "$argument" in
    --local) ;;
    --no-build) no_build=true ;;
    --build-only) build_only=true ;;
    --check-structure) check_only=true; arguments+=("$argument") ;;
    --check-domain) check_only=true; check_domain=true ;;
    --multi) multi=true; arguments+=("$argument") ;;
    *) arguments+=("$argument") ;;
  esac
done
cd "$ROOT"
mkdir -p "$ROOT/.logs"
. "$ROOT/scripts/run-helpers.sh"
if ! $build_only && ! $no_build && ! $check_only && ! $multi && server_running; then
  echo 'Using the running server (.logs/server.json)'
  java=$(local_java)
  exec "$java" "${java_flags[@]}" -cp "$e2e_classpath" MyGame.e2e.ProgramKt --attach "${arguments[@]}"
fi
if ! $no_build; then
  if server_running; then
    echo 'A server is already running. Stop it with Ctrl+C in its terminal before building.' >&2
    exit 1
  fi
  build_local installDist test
fi
$build_only && exit 0
$check_domain && exit 0
java=$(local_java)
exec "$java" "${java_flags[@]}" -cp "$e2e_classpath" MyGame.e2e.ProgramKt "${arguments[@]}"
