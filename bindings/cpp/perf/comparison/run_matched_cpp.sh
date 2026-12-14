#!/usr/bin/env bash
set -euo pipefail

if (( $# < 1 || $# > 2 )); then
  echo "usage: $0 OUTPUT_DIR [LOGICAL_STREAMS]" >&2
  exit 2
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
output_dir="$1"
logical_streams="${2:-10000}"
: "${ZLINK_CPP_COMPARISON_BINARY:?set ZLINK_CPP_COMPARISON_BINARY to the built executable}"
mkdir -p "$output_dir"
for mode in send request; do
  for payload in 1024 4096; do
    python3 "$script_dir/run_cell.py" \
      --mode "$mode" --payload-size "$payload" --concurrency "$logical_streams" \
      --binary "$ZLINK_CPP_COMPARISON_BINARY" \
      --warmup-seconds 2 --duration-seconds 5 \
      --output "$output_dir/cpp-${mode}-${payload}.json"
  done
done
