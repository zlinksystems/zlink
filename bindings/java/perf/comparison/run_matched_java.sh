#!/usr/bin/env bash
set -euo pipefail

if (( $# < 2 || $# > 3 )); then
  echo "usage: $0 LANGUAGE OUTPUT_DIR [LOGICAL_STREAMS]" >&2
  exit 2
fi

language="$1"
if [[ "$language" != java && "$language" != kotlin ]]; then
  echo "LANGUAGE must be java or kotlin" >&2
  exit 2
fi
output_dir="$2"
logical_streams="${3:-10000}"
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
install_dir="$script_dir/$language/build/install/zlink-binding-comparison-$language"
launcher="$install_dir/bin/zlink-binding-comparison-$language"
jar="$install_dir/lib/comparison-$language.jar"
mkdir -p "$output_dir"
for mode in send request; do
  for payload in 1024 4096; do
    python3 "$script_dir/run_cell.py" \
      --language "$language" --mode "$mode" --payload-size "$payload" \
      --concurrency "$logical_streams" --warmup-seconds 2 --duration-seconds 5 \
      --launcher "$launcher" --jar "$jar" \
      --output "$output_dir/$language-$mode-$payload.json"
  done
done
