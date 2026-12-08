#!/usr/bin/env bash
# Optional controls: SOURCE_CPUS and TARGET_CPUS (taskset CPU lists).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../runner_common.sh
source "${ROOT_DIR}/../runner_common.sh"
bench_init dotnet "grpc-dotnet,zlink-dotnet,zlink-framework-dotnet,zlink-dotnet-json,zlink-framework-dotnet-json" \
  "request-serial,request-backpressure,send-saturation"

CONFIGURATION=Release
BENCH_TARGET_ROOT="${BENCH_TARGET_ROOT:-${ROOT_DIR}}"

if [[ "${SKIP_BUILD}" != 1 ]]; then
  "${ROOT_DIR}/build.sh"
fi

check_ports_free 5200 5219
mkdir -p "${OUTPUT_DIR}"
b_pid=""
a_pid=""
trap cleanup_cell EXIT

for run in $(seq 1 "${RUNS}"); do
  run_id="${RUN_STAMP}-run${run}"
  for impl in "${implementations[@]}"; do
    target_impl="${TARGET_IMPLEMENTATION:-${impl}}"
    case "${impl}" in
      grpc-dotnet)
        trigger_url="http://127.0.0.1:5200"
        source_stats_url="http://127.0.0.1:5201"
        ;;
      zlink-dotnet|zlink-dotnet-json)
        trigger_url="http://127.0.0.1:5205"
        source_stats_url="http://127.0.0.1:5206"
        ;;
      zlink-framework-dotnet|zlink-framework-dotnet-json)
        trigger_url="http://127.0.0.1:5212"
        source_stats_url="http://127.0.0.1:5213"
        ;;
    esac
    case "${target_impl}" in
      grpc-dotnet)
        target_endpoint="http://127.0.0.1:5202"
        target_command_endpoint=""
        target_stats_url="http://127.0.0.1:5203"
        target_project="${BENCH_TARGET_ROOT}/GrpcServer/WithGrpcBench.GrpcServer.csproj"
        target_args=(--url "${target_endpoint}" --metrics-url "${target_stats_url}")
        ;;
      zlink-dotnet|zlink-dotnet-json)
        target_endpoint="tcp://127.0.0.1:5207"
        target_command_endpoint="tcp://127.0.0.1:5208"
        target_stats_url="http://127.0.0.1:5209"
        target_project="${BENCH_TARGET_ROOT}/ZLinkRawServer/WithGrpcBench.ZLinkRawServer.csproj"
        target_args=(--endpoint "${target_endpoint}" --command-endpoint "${target_command_endpoint}" --metrics-url "${target_stats_url}")
        ;;
      zlink-framework-dotnet|zlink-framework-dotnet-json)
        target_endpoint="tcp://127.0.0.1:5214"
        target_command_endpoint=""
        target_stats_url="http://127.0.0.1:5215"
        target_project="${BENCH_TARGET_ROOT}/ZLinkServer/WithGrpcBench.ZLinkServer.csproj"
        target_args=(--endpoint "${target_endpoint}" --metrics-url "${target_stats_url}")
        ;;
    esac
    if [[ "${target_impl}" == *-json ]]; then
      target_args+=(--game-json)
    fi
    if [[ "${impl}" == zlink-dotnet && "${target_impl}" == zlink-framework-dotnet ]]; then
      target_command_endpoint="${target_endpoint}"
    fi

    for pattern in "${patterns[@]}"; do
      for payload in "${payloads[@]}"; do
        bench_skip_cell "${impl}" "${pattern}" "${payload}" && continue
        bench_begin_cell
        if [[ "${target_impl}" == "${impl}" ]]; then
          cell_id="${impl}-${pattern}-${payload}"
        else
          cell_id="cross-${impl}-to-${target_impl}-${pattern}-${payload}"
        fi
        cell_dir="$(bench_cell_dir "${run}" "${impl}" "${pattern}" "${payload}")"
        mkdir -p "${cell_dir}"
        target_log="${cell_dir}/target.log"
        source_log="${cell_dir}/source.log"
        target_stats_file="${cell_dir}/target-stats.json"
        echo "[bench] cell=${cell_id} run=${run}: start B then A" >&2

        target_process=(dotnet run --no-build -c "${CONFIGURATION}" --project "${target_project}" -- "${target_args[@]}")
        if [[ -n "${TARGET_CPUS:-}" ]]; then
          target_process=(taskset -c "${TARGET_CPUS}" "${target_process[@]}")
        fi
        setsid "${target_process[@]}" >"${target_log}" 2>&1 &
        b_pid=$!
        wait_for_stats "${target_stats_url}" 0

        source_args=(
          --implementation "${impl}" --scenario "${pattern}" --payload-size "${payload}"
          --request-window "${WINDOW}" --submit-concurrency "${SUBMIT_CONCURRENCY}"
          --latency-sample-limit "${LATENCY_SAMPLE_LIMIT}"
          --warmup-seconds "${WARMUP_SECONDS}" --drain-bound-ms "${DRAIN_BOUND_MS}"
          --trigger-url "${trigger_url}" --stats-url "${source_stats_url}"
          --target-endpoint "${target_endpoint}" --target-stats-url "${target_stats_url}"
          --raw-socket router
          --output "${cell_dir}" --report-file report.txt
          --configuration "${CONFIGURATION}" --timeout-seconds "${TIMEOUT_SECONDS}"
        )
        if [[ -n "${target_command_endpoint}" ]]; then
          source_args+=(--target-command-endpoint "${target_command_endpoint}")
        fi
        source_process=(dotnet run --no-build -c "${CONFIGURATION}" --project "${ROOT_DIR}/Client/WithGrpcBench.Client.csproj" -- "${source_args[@]}")
        if [[ -n "${SOURCE_CPUS:-}" ]]; then
          source_process=(taskset -c "${SOURCE_CPUS}" "${source_process[@]}")
        fi
        setsid "${source_process[@]}" >"${source_log}" 2>&1 &
        a_pid=$!
        wait_for_stats "${source_stats_url}" 1

        bench_run_cell "${trigger_url}" "${source_stats_url}" "${target_stats_url}" \
          "${run_id}" "${cell_id}" "${impl}" "${pattern}" "${payload}" \
          "$((WARMUP_SECONDS * 1000))" "${cell_dir}/results.json" "${target_stats_file}"

        bench_record_quick_cell "${cell_dir}/results.json"
        cleanup_cell
        wait_for_ports_free 5200 5219
      done
    done
  done
done

echo "[bench] results=${OUTPUT_DIR}" >&2
