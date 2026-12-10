#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

cpp_protoc=${CPP_PROTOC:?set CPP_PROTOC to Conan protobuf/6.33.5 bin/protoc}
dotnet_protoc=${DOTNET_PROTOC:-"${NUGET_PACKAGES:-$HOME/.nuget/packages}/grpc.tools/2.62.0/tools/linux_x64/protoc"}
java_protoc=${JAVA_PROTOC:?set JAVA_PROTOC to Maven protoc 4.30.2 linux-x86_64 executable}
[[ $("$cpp_protoc" --version) == 'libprotoc 33.5' ]]
[[ $("$dotnet_protoc" --version) == 'libprotoc 25.1' ]]
[[ $("$java_protoc" --version) == 'libprotoc 30.2' ]]

"$cpp_protoc" -I proto --cpp_out=generated/cpp proto/service_commands.proto
"$dotnet_protoc" -I proto --csharp_out=internal_access:generated/dotnet proto/service_commands.proto
"$java_protoc" -I proto --java_out=generated/java proto/service_commands.proto
node node/node_modules/.bin/pbjs -t static-module -w commonjs \
  -o generated/node/service_commands.js proto/service_commands.proto
node node/node_modules/.bin/pbts -o generated/node/service_commands.d.ts generated/node/service_commands.js
