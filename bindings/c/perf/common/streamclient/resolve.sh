#!/usr/bin/env bash
set -euo pipefail

STREAMCLIENT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
C_BINDING_DIR="$(cd "${STREAMCLIENT_DIR}/../../.." && pwd)"
OVERRIDE="${1:-}"
BUILD_DIR="${2:-${C_BINDING_DIR}/build}"

if [[ -n "${OVERRIDE}" ]]; then
  if [[ ! -f "${OVERRIDE}" || ! -x "${OVERRIDE}" ]]; then
    echo "Error: PERF_STREAM_CLIENT is not an executable file: ${OVERRIDE}" >&2
    exit 1
  fi
  CLIENT="$(cd "$(dirname "${OVERRIDE}")" && pwd)/$(basename "${OVERRIDE}")"
else
  CLIENT="${BUILD_DIR}/perf/perf_stream_client"
  BUILD_CONFIG=()
  case "${OSTYPE}" in
    msys*|mingw*|cygwin*)
      BUILD_DIR="${2:-${C_BINDING_DIR}/build/windows-x64}"
      CLIENT="${BUILD_DIR}/perf/Release/perf_stream_client.exe"
      BUILD_CONFIG=(--config Release)
      ;;
  esac

  # Never reconfigure a C build tree that another tool configured without the
  # perf targets: STREAM_CLIENT_ONLY would drop that tree's own targets.
  if [[ -f "${BUILD_DIR}/CMakeCache.txt" ]] &&
     ! grep -Eq '^ZLINK_C_BUILD_(BENCHMARKS|STREAM_CLIENT_ONLY):BOOL=ON$' "${BUILD_DIR}/CMakeCache.txt"; then
    echo "Error: ${BUILD_DIR} is a C build without perf targets; configure it with -DZLINK_C_BUILD_BENCHMARKS=ON or set PERF_STREAM_CLIENT." >&2
    exit 1
  fi
  if [[ ! -f "${BUILD_DIR}/CMakeCache.txt" ]]; then
    if ! cmake -S "${C_BINDING_DIR}" -B "${BUILD_DIR}" -DCMAKE_BUILD_TYPE=Release \
        -DENABLE_LTO=OFF -DZLINK_C_BUILD_STREAM_CLIENT_ONLY=ON >&2; then
      echo "Error: could not configure the shared STREAM client in ${BUILD_DIR}." >&2
      exit 1
    fi
  fi
  if ! cmake --build "${BUILD_DIR}" "${BUILD_CONFIG[@]}" --target perf_stream_client >&2; then
    echo "Error: could not build the CMake target perf_stream_client in ${BUILD_DIR}." >&2
    exit 1
  fi
  # Windows single-config generators place executables directly in perf/.
  if [[ ${#BUILD_CONFIG[@]} -gt 0 && ! -f "${CLIENT}" ]]; then
    CLIENT="${BUILD_DIR}/perf/perf_stream_client.exe"
  fi
  if [[ ! -f "${CLIENT}" || ! -x "${CLIENT}" ]]; then
    echo "Error: the CMake target perf_stream_client did not produce an executable at ${CLIENT}." >&2
    exit 1
  fi
fi

case "${OSTYPE}" in
  msys*|mingw*|cygwin*) CLIENT="$(cygpath -am "${CLIENT}")" ;;
esac
printf 'Perf STREAM client: %s\n' "${CLIENT}" >&2
printf '%s\n' "${CLIENT}"
