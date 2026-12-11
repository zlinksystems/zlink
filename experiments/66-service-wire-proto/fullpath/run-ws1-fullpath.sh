#!/usr/bin/env bash
# Full-path record harness (#66 pass 5 vs today's codec). Run on ws1 only by the supervisor.
# usage: run-ws1-fullpath.sh [iterations=100000] [rounds=4]
#   rounds must be even: odd rounds run today-first, even rounds pass5-first, so both orders are equally often.
#   The summary reports, per cell, the median and the min-max over the rounds (summarize-fullpath.py).
# env: CPP_PROTOC (protoc 33.5), JAVA_PROTOC (protoc 30.2), DOTNET_PROTOC (protoc 25.1, default nuget grpc.tools 2.62.0),
#      PROTOBUF_CPP_CMAKE_DIR (Conan generators dir with protobuf-config.cmake 6.33.5), PROTOBUF_JAVA_JAR (protobuf-java 4.30.2,
#      checked against its manifest by build.sh java), FULLPATH_RESULTS_DIR (raw lines and summary are kept there as
#      raw-<time>.txt and summary-<time>.txt; default results/ next to this script)
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
iterations=${1:-100000}
rounds=${2:-4}
[[ "$iterations" =~ ^[1-9][0-9]*$ ]] || { echo "iterations must be a positive integer" >&2; exit 2; }
[[ "$rounds" =~ ^[1-9][0-9]*$ ]] || { echo "rounds must be a positive integer" >&2; exit 2; }
(( rounds % 2 == 0 )) || { echo "rounds must be even (alternating today-first / pass5-first)" >&2; exit 2; }
: "${CPP_PROTOC:?set to Conan protobuf/6.33.5 bin/protoc}"
: "${JAVA_PROTOC:?set to Maven protoc 30.2 linux-x86_64 executable}"
: "${PROTOBUF_CPP_CMAKE_DIR:?set to the locked Conan generators directory containing protobuf-config.cmake}"
: "${PROTOBUF_JAVA_JAR:?set to the protobuf-java-4.30.2.jar path}"
export DOTNET_PROTOC=${DOTNET_PROTOC:-"${NUGET_PACKAGES:-$HOME/.nuget/packages}/grpc.tools/2.62.0/tools/linux_x64/protoc"}
[[ $("$CPP_PROTOC" --version) == 'libprotoc 33.5' ]]
[[ $("$DOTNET_PROTOC" --version) == 'libprotoc 25.1' ]]
[[ $("$JAVA_PROTOC" --version) == 'libprotoc 30.2' ]]
export PROTOC="$DOTNET_PROTOC" JAVA_PROTOC PROTOBUF_CPP_CMAKE_DIR PROTOBUF_JAVA_JAR
FULLPATH_RESULTS_DIR=$(realpath -m "${FULLPATH_RESULTS_DIR:-$PWD/results}")
mkdir -p "$FULLPATH_RESULTS_DIR"
export FULLPATH_RESULTS_DIR

# Lock first: ws1-measure-gate stops the CI runner only while a measurement lock is held,
# and ws1-runner-idle.sh waits for that stop (call it after the lock exists).
exec flock /tmp/zlink-measure-p66.lock bash -euo pipefail -c '
  iterations=$1
  rounds=$2
  "$HOME/bin/ws1-runner-idle.sh"
  # protoc 33.5 generated C++ for the pass 5 schema and the raw result lines, kept out of the tree
  PASS5_CPP_DIR=$(mktemp -d /tmp/p66-fullpath-cpp.XXXXXX)
  RAW=$(mktemp /tmp/p66-fullpath-raw.XXXXXX)
  export PASS5_CPP_DIR
  stamp=$(date +%Y%m%dT%H%M%S)
  # keep the raw lines before they are removed (also when the run fails half way)
  trap "cp \"$RAW\" \"$FULLPATH_RESULTS_DIR/raw-$stamp.txt\"; rm -rf \"$PASS5_CPP_DIR\" \"$RAW\"" EXIT
  "$CPP_PROTOC" -I . --cpp_out="$PASS5_CPP_DIR" service-wire-v1.proto
  ./build.sh cpp
  ./build.sh dotnet
  ./build.sh java
  ./build.sh node

  # run_lang <language> <command...>: print the measure lines and keep them, prefixed with language, round and order
  run_lang() {
    local lang=$1
    shift
    "$@" | sed "s/^/$lang $round $order /" | tee -a "$RAW"
  }
  for ((round = 1; round <= rounds; round++)); do
    if (( round % 2 )); then order=today-first; else order=pass5-first; fi
    for connections in 1 4; do
      echo "round $round order $order connections $connections"
      run_lang cpp .build/cpp/fullpath --measure "$connections" "$iterations" "$order"
      run_lang dotnet dotnet dotnet/bin/Release/net10.0/FullPath.dll --measure "$connections" "$iterations" "$order"
      run_lang java java -cp ".build/java:$PROTOBUF_JAVA_JAR" systems.zlink.framework.runtime.internal.service.FullPath --measure "$connections" "$iterations" "$order"
      run_lang node node node/fullpath.cjs --measure "$connections" "$iterations" "$order"
    done
  done
  echo "summary: iterations $iterations rounds $rounds (median [min-max] of us/record over rounds)"
  python3 summarize-fullpath.py "$RAW" | tee "$FULLPATH_RESULTS_DIR/summary-$stamp.txt"
' bash "$iterations" "$rounds"
