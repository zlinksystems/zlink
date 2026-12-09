#!/usr/bin/env bash
set -euo pipefail

STREAMCLIENT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
C_BINDING_DIR="$(cd "${STREAMCLIENT_DIR}/../../.." && pwd)"
CANONICAL="${C_BINDING_DIR}/build/perf/perf_stream_client"
FALLBACK="${STREAMCLIENT_DIR}/build/perf_stream_client"
OVERRIDE="${1:-}"

for candidate in "${OVERRIDE}" "${CANONICAL}" "${FALLBACK}"; do
  if [[ -f "${candidate}" && -x "${candidate}" ]]; then
    printf '%s\n' "${candidate}"
    exit 0
  fi
done

if bash "${STREAMCLIENT_DIR}/build.sh" >/dev/null && [[ -f "${FALLBACK}" && -x "${FALLBACK}" ]]; then
  printf '%s\n' "${FALLBACK}"
  exit 0
fi

echo "Error: shared perf_stream_client not found at ${CANONICAL}; build.sh did not produce an executable at ${FALLBACK}." >&2
exit 1
