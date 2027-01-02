#!/usr/bin/env bash
set -euo pipefail
umask 077
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
no_build=false
build_only=false
arguments=()
check_only=false
for argument in "$@"; do
  case "$argument" in
    --local) ;;
    --no-build) no_build=true ;;
    --build-only) build_only=true ;;
    --check-structure|--check-domain) check_only=true; arguments+=("$argument") ;;
    *) arguments+=("$argument") ;;
  esac
done
cd "$ROOT"
mkdir -p "$ROOT/.logs"
. "$ROOT/scripts/run-helpers.sh"
if ! $build_only && ! $no_build && ! $check_only && server_running; then
  echo 'Using the running server (.logs/server.json)'
  java=$(local_java)
  exec "$java" --enable-native-access=ALL-UNNAMED -Dstdout.encoding=UTF-8 -Dstderr.encoding=UTF-8 -cp "$e2e_classpath" MyGame.e2e.ProgramKt --attach "${arguments[@]}"
fi
if ! $no_build; then
  assert_no_running_server
  build_local
fi
$build_only && exit 0
if ! java=$(local_java); then
  echo 'Build with ./run-e2e.sh --build-only before using --no-build.' >&2
  exit 1
fi
exec "$java" --enable-native-access=ALL-UNNAMED -Dstdout.encoding=UTF-8 -Dstderr.encoding=UTF-8 -cp "$e2e_classpath" MyGame.e2e.ProgramKt "${arguments[@]}"
