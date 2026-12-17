#!/usr/bin/env bash
set -euo pipefail
if (( $# < 2 || $# > 3 )); then
  echo "usage: $0 LANGUAGE OUTPUT_DIR [LOGICAL_STREAMS]" >&2
  exit 2
fi
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$script_dir/../../.." && pwd)"
language="$1"
output_dir="$2"
streams="${3:-10000}"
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
if [[ "$language" == node ]]; then
  peer_binary="$root/bindings/node/perf/comparison/peer.js"
fi
mkdir -p "$output_dir"
for mode in send request; do
  for payload in 1024 4096; do
    python3 "$script_dir/run_cell.py" --language "$language" \
      --launcher "$launcher" --peer-binary "$peer_binary" --binary "$binary" --build-provenance "$sidecar" \
      --mode "$mode" --payload-size "$payload" --concurrency "$streams" \
      --warmup-seconds 2 --duration-seconds 5 \
      --output "$output_dir/$language-$mode-$payload.json"
  done
done
