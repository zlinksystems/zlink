#!/usr/bin/env bash
set -euo pipefail

PERF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../perf" && pwd)"
CONFIGURATION="${1:-Debug}"
SINGLE_PROJECT="${PERF_DIR}/single/Zlink.BindingBench/Zlink.BindingBench.csproj"
PACED_PROJECT="${PERF_DIR}/tests/Zlink.BindingBench.PacedAdmission/Zlink.BindingBench.PacedAdmission.csproj"
SINGLE_CONTRACT_PROJECT="${PERF_DIR}/tests/Zlink.BindingBench.SingleContract/Zlink.BindingBench.SingleContract.csproj"

echo "[dotnet-tests] build single perf project"
dotnet build "${SINGLE_PROJECT}" -c "${CONFIGURATION}" -m:1

echo "[dotnet-tests] build multi perf and PacedAdmission projects"
dotnet build "${PACED_PROJECT}" -c "${CONFIGURATION}" -m:1

echo "[dotnet-tests] run PacedAdmission"
dotnet run --project "${PACED_PROJECT}" -c "${CONFIGURATION}" --no-build

echo "[dotnet-tests] build SingleContract"
dotnet build "${SINGLE_CONTRACT_PROJECT}" -c "${CONFIGURATION}" -m:1

echo "[dotnet-tests] run SingleContract"
dotnet run --project "${SINGLE_CONTRACT_PROJECT}" -c "${CONFIGURATION}" --no-build

echo "[dotnet-tests] run test_single_batch_contract.sh"
PERF_CONFIGURATION="${CONFIGURATION}" bash "${PERF_DIR}/tests/test_single_batch_contract.sh" --reuse-build

echo "[dotnet-tests] build and test comparison target"
COMPARISON_PROJECT="${PERF_DIR}/comparison/Zlink.BindingComparison.csproj"
dotnet build "${COMPARISON_PROJECT}" -c "${CONFIGURATION}" -m:1
python3 "${PERF_DIR}/../../perf/comparison/test_target.py" \
    "${PERF_DIR}/comparison/bin/${CONFIGURATION}/net8.0/Zlink.BindingComparison" --language dotnet

echo "[dotnet-tests] run test_multi_stream_contract.py"
python3 "${PERF_DIR}/tests/test_multi_stream_contract.py" --configuration "${CONFIGURATION}"
