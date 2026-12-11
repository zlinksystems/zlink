#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
target=${1:?expected cpp, dotnet, java or node}
mkdir -p ".build/$target"
case "$target" in
  cpp)
    : "${PASS5_CPP_DIR:?set directory with generated C++ sources}"
    python3 generate-rules.py cpp .build/cpp/rules.inc
    cmake -S cpp -B .build/cpp -DCMAKE_BUILD_TYPE=Release \
      -DPASS5_CPP_DIR="$PASS5_CPP_DIR" -DRULES_DIR="$PWD/.build/cpp" \
      -DLOCAL_PROTOBUF="${LOCAL_PROTOBUF:-OFF}" -DCMAKE_PREFIX_PATH="${PROTOBUF_CPP_CMAKE_DIR:-}" ${PROTOBUF_CPP_CMAKE_DIR:+-Dprotobuf_DIR="$PROTOBUF_CPP_CMAKE_DIR"}
    cmake --build .build/cpp --parallel
    ;;
  dotnet)
    "${PROTOC:-protoc}" -I . --csharp_out=.build/dotnet service-wire-v1.proto
    python3 generate-rules.py cs .build/dotnet/Rules.cs
    dotnet build -c Release --disable-build-servers dotnet/FullPath.csproj
    ;;
  java)
    # the runtime pins protobuf-java 4.30.2: refuse any other jar (Bundle-Version in the jar manifest)
    python3 - "${PROTOBUF_JAVA_JAR:?set protobuf-java-4.30.2.jar path}" <<'PY'
import re, sys, zipfile
manifest = zipfile.ZipFile(sys.argv[1]).read("META-INF/MANIFEST.MF").decode().replace("\r\n ", "").replace("\n ", "")
found = re.search(r"^Bundle-Version: *(\S+)", manifest, re.M)
if not found or found.group(1) != "4.30.2":
    sys.exit(f"protobuf-java 4.30.2 required, {sys.argv[1]} has {found.group(1) if found else 'no Bundle-Version'}")
PY
    "${JAVA_PROTOC:-protoc}" -I . --java_out=.build/java service-wire-v1.proto
    python3 generate-rules.py java .build/java/Rules.java
    wire=../../../framework/runtime/wire/generated/jvm
    javac -cp "${PROTOBUF_JAVA_JAR:?set protobuf-java-4.30.2.jar path}" -d .build/java \
      "$wire/ServiceWireCodec.java" "$wire/ServiceWireConstants.java" "$wire/ServiceWirePilotCodec.java" \
      .build/java/zlink/framework/service/v1/ServiceWireV1.java .build/java/Rules.java java/RuntimePort.java java/FullPath.java
    ;;
  node) ./node/build.sh ;;
  *) echo "unknown harness: $target" >&2; exit 2 ;;
esac
