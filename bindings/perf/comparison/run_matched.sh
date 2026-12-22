#!/usr/bin/env bash
set -euo pipefail
if (( $# < 3 )); then
  echo "usage: $0 LANGUAGE OUTPUT_DIR RUN_ID [LOGICAL_STREAMS [FRAMEWORK_OPTIONS...]]" >&2
  echo "Prepare the Framework role build and use the same options and environment for both runs." >&2
  exit 2
fi
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$script_dir/../../.." && pwd)"
language="$1"
output_dir="$2"
run_id="$3"
shift 3
streams=10000
if (( $# > 0 )); then
  streams="$1"
  shift
fi
case "$language" in
  cpp)
    binary="${ZLINK_CPP_COMPARISON_BINARY:?set ZLINK_CPP_COMPARISON_BINARY}"
    launcher="$binary"
    sidecar="$binary.build.json"
    ;;
  dotnet)
    launcher="$root/bindings/dotnet/perf/comparison/bin/Release/net8.0/Zlink.BindingComparison"
    binary="$launcher.dll"
    sidecar="$binary.build.json"
    ;;
  node)
    launcher="$(command -v node)"
    binary="$root/bindings/node/build/Release/zlink.node"
    sidecar="$root/bindings/node/build/Release/comparison.build.json"
    ;;
  java|kotlin)
    install="$root/bindings/java/perf/comparison/$language/build/install/zlink-binding-comparison-$language"
    launcher="$install/bin/zlink-binding-comparison-$language"
    binary="$install/lib/comparison-$language.jar"
    sidecar="$binary.source.json"
    ;;
  *)
    echo "unsupported language: $language" >&2
    exit 2
    ;;
esac
peer_binary="$launcher"
perf_dir="$root/framework/languages/$language/perf"
if [[ "$language" == kotlin ]]; then
  perf_dir="$root/framework/languages/java/perf/kotlin"
fi
if [[ "$language" == node ]]; then
  peer_binary="$root/bindings/node/perf/comparison/peer.js"
fi
mkdir -p "$output_dir"
seconds="$(cd "$root/framework/perf/runner" && python3 -c \
  'import scenarios as s; print(s.STREAM_COMPARISON_WARMUP_SECONDS, s.STREAM_COMPARISON_DURATION_SECONDS)')"
read -r warmup duration <<< "$seconds"
for mode in send request; do
  for payload in 1024 4096; do
    cell_identity="$(python3 "$root/framework/perf/runner/runner.py" single "$@" --language "$language" \
      --perf-dir "$perf_dir" --scenario stream-clientserver-comparison \
      --mode "$mode" --payload-size "$payload" --logical-streams "$streams" \
      --warmup-seconds "$warmup" --duration-seconds "$duration" --run-id "$run_id" --print-cell-identity)"
    cell_id="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["cellId"])' <<< "$cell_identity")"
    python3 "$script_dir/run_cell.py" --language "$language" \
      --launcher "$launcher" --peer-binary "$peer_binary" --binary "$binary" --build-provenance "$sidecar" \
      --mode "$mode" --payload-size "$payload" --concurrency "$streams" \
      --warmup-seconds "$warmup" --duration-seconds "$duration" \
      --run-id "$run_id" --cell-id "$cell_id" \
      --output "$output_dir/$language-$mode-$payload.json"
  done
done
