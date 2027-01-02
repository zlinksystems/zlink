#!/usr/bin/env bash
set -euo pipefail
umask 077
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"
. "$ROOT/scripts/run-helpers.sh"

if [[ $# -gt 1 ]]; then
  echo 'Usage: ./run-server.sh [single|session|room|api]' >&2
  exit 1
fi
assert_no_running_server
echo 'Preparing: building the server (the first run downloads the Framework prebuilt)...'
build_local
echo 'Build complete. Starting server...'
if [[ $# -eq 1 && "$1" != single ]]; then
  exec "$ROOT/build/bin/my-game-server" "$1"
fi
exec "$runner" --root "$ROOT" --serve
