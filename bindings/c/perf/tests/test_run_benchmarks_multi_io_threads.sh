#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
C_PERF_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
ROOT_DIR="$(cd "${C_PERF_DIR}/../../.." && pwd)"
TEMP_DIR="$(mktemp -d /tmp/zlink-multi-io-threads.XXXXXX)"
MIRROR="${TEMP_DIR}/repo"
FAKE_BIN="${TEMP_DIR}/bin"
CAPTURE_FILE="${TEMP_DIR}/comparison-invocation.txt"

cleanup() {
  rm -rf -- "${TEMP_DIR}"
}
trap cleanup EXIT

mkdir -p \
  "${MIRROR}/bindings/c/perf" \
  "${MIRROR}/bindings/c/build/perf" \
  "${MIRROR}/bindings/tools" \
  "${MIRROR}/core/build/lib" \
  "${FAKE_BIN}"
cp "${C_PERF_DIR}/run_benchmarks_multi.sh" "${MIRROR}/bindings/c/perf/run_benchmarks_multi.sh"
chmod +x "${MIRROR}/bindings/c/perf/run_benchmarks_multi.sh"
ln -s "${ROOT_DIR}/bindings/tools/local_core_runtime.sh" "${MIRROR}/bindings/tools/local_core_runtime.sh"
ln -s "${C_PERF_DIR}/core_build_symlink.sh" "${MIRROR}/bindings/c/perf/core_build_symlink.sh"
ln -s "${C_PERF_DIR}/run_comparison.py" "${MIRROR}/bindings/c/perf/run_comparison.py"
ln -s "${ROOT_DIR}/VERSION" "${MIRROR}/VERSION"
: > "${MIRROR}/core/build/lib/libzlink.so"

for target in comp_src_dealer_dealer_server comp_src_dealer_dealer_client; do
  : > "${MIRROR}/bindings/c/build/perf/${target}"
  chmod +x "${MIRROR}/bindings/c/build/perf/${target}"
done

cat > "${FAKE_BIN}/python3" <<'PYTHON'
#!/usr/bin/env bash
set -euo pipefail

{
  index=0
  for argument in "$@"; do
    printf 'ARG[%d]=%q\n' "${index}" "${argument}"
    ((++index))
  done
  printf 'ENV PERF_IO_THREADS=%s\n' "${PERF_IO_THREADS:-<unset>}"
  printf 'ENV PERF_MULTI_SERVER_IO_THREADS=%s\n' "${PERF_MULTI_SERVER_IO_THREADS:-<unset>}"
} > "${IO_THREAD_TEST_CAPTURE}"

for argument in "$@"; do
  if [[ "${argument}" == "--io-threads" ]]; then
    echo "MOCK COMPARISON ERROR: unsupported option --io-threads" >&2
    exit 42
  fi
done
PYTHON
chmod +x "${FAKE_BIN}/python3"

cat > "${FAKE_BIN}/ldd" <<'LDD'
#!/usr/bin/env bash
set -euo pipefail
printf '\tlibzlink.so.0 => %s (0x00000000)\n' "${EXPECTED_CORE_RUNTIME}"
LDD
chmod +x "${FAKE_BIN}/ldd"

cat > "${FAKE_BIN}/git" <<'GIT'
#!/usr/bin/env bash
set -euo pipefail
if [[ "$#" -eq 4 && "$1" == "-C" && "$3" == "rev-parse" && "$4" == "HEAD" ]]; then
  printf 'test-revision\n'
  exit 0
fi
if [[ "$#" -eq 6 && "$1" == "-C" && "$3" == "diff" \
    && "$4" == "--quiet" && "$5" == "--" && "$6" == "core" ]]; then
  exit 0
fi
echo "Unexpected git invocation in test: $*" >&2
exit 1
GIT
chmod +x "${FAKE_BIN}/git"

RUNNER="${MIRROR}/bindings/c/perf/run_benchmarks_multi.sh"
CORE_RUNTIME="${MIRROR}/core/build/lib/libzlink.so"
set +e
env -u PERF_IO_THREADS \
  EXPECTED_CORE_RUNTIME="${CORE_RUNTIME}" \
  IO_THREAD_TEST_CAPTURE="${CAPTURE_FILE}" \
  PERF_SKIP_MEMORY_CHECK=1 \
  PERF_SKIP_NOFILE_CHECK=1 \
  PATH="${FAKE_BIN}:${PATH}" \
  "${RUNNER}" \
    --reuse-build \
    --pattern DEALER_DEALER \
    --transports tcp \
    --duration 1 \
    --io-threads 7 \
    --server-io-threads 2 \
  > "${TEMP_DIR}/runner-output.txt" 2>&1
RUNNER_STATUS=$?
set -e

cat "${TEMP_DIR}/runner-output.txt"
if [[ -f "${CAPTURE_FILE}" ]]; then
  cat "${CAPTURE_FILE}"
else
  echo "FAIL: fake comparison command was not invoked." >&2
  exit 1
fi

if [[ "${RUNNER_STATUS}" -ne 0 ]]; then
  echo "FAIL: runner exited with status ${RUNNER_STATUS}." >&2
  exit "${RUNNER_STATUS}"
fi
if ! grep -Eq '^ENV PERF_IO_THREADS=7$' "${CAPTURE_FILE}"; then
  echo "FAIL: --io-threads value was not passed as PERF_IO_THREADS." >&2
  exit 1
fi
if grep -Eq '^ARG\[[0-9]+\]=--io-threads$' "${CAPTURE_FILE}"; then
  echo "FAIL: --io-threads was passed to run_comparison.py as an argument." >&2
  exit 1
fi
if ! grep -Eq '^ENV PERF_MULTI_SERVER_IO_THREADS=2$' "${CAPTURE_FILE}"; then
  echo "FAIL: explicit server I/O thread setting was not preserved." >&2
  exit 1
fi

echo "PASS: --io-threads reached run_comparison.py only as PERF_IO_THREADS."
