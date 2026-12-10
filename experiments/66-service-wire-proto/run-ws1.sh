#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
iterations=${1:-100000}
: "${PROTOBUF_CPP_CMAKE_DIR:?set to the locked Conan generators directory containing protobuf-config.cmake}"
: "${PROTOBUF_JAVA_JAR:?set to the protobuf-java-4.30.2.jar path}"

# Take the lock first: ws1-measure-gate stops the CI runner only while a measurement lock is held,
# and ws1-runner-idle.sh waits for that stop (its header: call it after creating the lock).
exec flock /tmp/zlink-measure-p66.lock bash -euo pipefail -c '
  iterations=$1
  "$HOME/bin/ws1-runner-idle.sh"
  cmake -S cpp -B .build/cpp -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_PREFIX_PATH="$PROTOBUF_CPP_CMAKE_DIR" -Dprotobuf_DIR="$PROTOBUF_CPP_CMAKE_DIR"
  cmake --build .build/cpp --parallel
  dotnet build -c Release --disable-build-servers dotnet/Harness.csproj
  ./java/build.sh
  ./node/build.sh

  .build/cpp/wire-compare fixtures.tsv --measure "$iterations"
  dotnet dotnet/bin/Release/net10.0/Harness.dll fixtures.tsv --measure "$iterations"
  java -cp ".build/java:$PROTOBUF_JAVA_JAR" systems.zlink.framework.runtime.internal.service.Harness fixtures.tsv --measure "$iterations"
  node node/harness.cjs --measure "$iterations"
' bash "$iterations"
