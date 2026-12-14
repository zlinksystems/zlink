#!/usr/bin/env bash
set -euo pipefail

if (( $# < 2 || $# > 3 )) || [[ $1 != dotnet && $1 != node ]]; then
  echo "usage: $0 dotnet|node OUTPUT_DIR [LOGICAL_STREAMS]" >&2
  exit 2
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
language="$1"
output_dir="$2"
streams="${3:-10000}"
if [[ $language == dotnet ]]; then
  binary="$root/bindings/dotnet/perf/comparison/bin/Release/net8.0/Zlink.BindingComparison"
  sidecar="$binary.dll.build.json"
else
  binary="$(command -v node)"
  sidecar="$root/bindings/node/build/Release/zlink.node.build.json"
fi

taskset -c 8-31 nice -n 10 python3 "$root/bindings/perf/build_comparison.py" "$language"
mkdir -p "$output_dir"
for mode in send request; do
  for payload in 1024 4096; do
    taskset -c 8-31 nice -n 10 python3 "$root/bindings/perf/run_cell.py" \
      --language "$language" --binary "$binary" --build-provenance "$sidecar" \
      --mode "$mode" --payload-size "$payload" --concurrency "$streams" \
      --warmup-seconds 2 --duration-seconds 5 \
      --output "$output_dir/$language-$mode-$payload.json"
  done
done
