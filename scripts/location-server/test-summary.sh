#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

root=$(git rev-parse --show-toplevel)
log="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/location-test.json"
cd "$root/framework/location-server"
status=0
go test -count=1 -json -timeout 30m ./... | tee "$log" || status=$?
go run "$root/scripts/location-server/summarize.go" < "$log" | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
exit "$status"
