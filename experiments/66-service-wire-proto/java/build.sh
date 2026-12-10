#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
wire=../../framework/runtime/wire/generated/jvm
mkdir -p .build/java
javac -cp "${PROTOBUF_JAVA_JAR:?set PROTOBUF_JAVA_JAR to protobuf-java-4.30.2.jar}" \
  -d .build/java "$wire/ServiceWireCodec.java" "$wire/ServiceWireConstants.java" \
  generated/java/zlink/experiment/service/v1/ServiceCommands.java java/Harness.java
