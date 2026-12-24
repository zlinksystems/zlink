#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Usage: wait_for_location LOG LIVENESS_COMMAND [ARG ...]
wait_for_location() {
  local log=$1 attempt endpoint
  shift
  for ((attempt=0; attempt<300; attempt++)); do
    if endpoint=$(awk '/^\{.*"listen".*\}/ { print; exit }' "$log" |
      python3 -c '
import json, re, sys
line = sys.stdin.readline()
if not line:
    sys.exit(1)
ready = json.loads(line)
if ready.get("version") != sys.argv[1]:
    sys.exit(1)
match = re.fullmatch(r"127\.0\.0\.1:([1-9][0-9]{0,4})", ready.get("listen", ""))
if not match or int(match[1]) > 65535:
    sys.exit(1)
print("http://" + ready["listen"])
' "${LOCATION_SERVER_VERSION:-dev}" 2>/dev/null); then
      printf '%s\n' "$endpoint"
      return
    fi
    "$@" || break
    sleep 0.2
  done
  printf 'Location Server did not announce a loopback address in %s\n' "$log" >&2
  cat "$log" >&2
  return 1
}
