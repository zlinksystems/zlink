#!/usr/bin/env bash
# prune_reports must not end in SIGPIPE (exit 141) under `set -o pipefail`.
# The old `sort | head -n N | while ...` pipeline fails when `head` has read its N lines and exits while `sort`
# is still writing. A slow `sort` shim makes that race deterministic.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PERF_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT

REAL_SORT="$(command -v sort)"
mkdir -p "${WORK}/shim"
cat > "${WORK}/shim/sort" <<SHIM
#!/usr/bin/env bash
"${REAL_SORT}" "\$@" | while IFS= read -r line; do printf '%s\n' "\${line}"; sleep 0.01; done
SHIM
chmod +x "${WORK}/shim/sort"

for script in run_benchmarks.sh run_benchmarks_multi.sh; do
    report_dir="${WORK}/${script%.sh}"
    mkdir -p "${report_dir}"
    for i in $(seq -w 1 105); do
        : > "${report_dir}/perf_rust_${i}.txt"
    done

    # Extract the function under test exactly as shipped.
    body="$(sed -n '/^prune_reports() {/,/^}/p' "${PERF_DIR}/${script}")"
    [[ -n "${body}" ]] || { echo "FAIL ${script}: prune_reports not found"; exit 1; }

    rc=0
    ( set -euo pipefail; PATH="${WORK}/shim:${PATH}"; REPORT_PREFIX="perf_rust_"; eval "${body}"; prune_reports "${report_dir}" ) || rc=$?
    left="$(find "${report_dir}" -maxdepth 1 -type f | wc -l | tr -d ' ')"
    if [[ "${rc}" -ne 0 || "${left}" -ne 100 ]]; then
        echo "FAIL ${script}: rc=${rc} files_left=${left} (want rc=0, 100)"
        exit 1
    fi
    echo "OK ${script}: rc=0 files_left=${left}"
done
