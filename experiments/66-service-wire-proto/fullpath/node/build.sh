#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
deps=../node/node_modules
if [[ ! -x "$deps/.bin/pbjs" ]]; then
  npm --prefix ../node ci --ignore-scripts --no-audit --no-fund
fi
mkdir -p .build/node
"$deps/.bin/tsc" --strict --skipLibCheck --target ES2022 --module commonjs \
  --outDir .build/node ../../../framework/runtime/wire/generated/node/service_wire_codec.generated.ts \
  ../../../framework/runtime/wire/generated/node/service_wire_pilot_codec.generated.ts
# The runtime receive-side functions the today side calls, compiled unchanged from framework/languages/node.
"$deps/.bin/tsc" -p node/tsconfig.runtime.json
shim=.build/node/runtime/node_modules/@zlink-systems/stream-wire
mkdir -p "$shim"
printf %s '{"name":"@zlink-systems/stream-wire","main":"../../../stream-wire/src/index.js"}' > "$shim/package.json"
"$deps/.bin/pbjs" -t static-module -w commonjs --dependency ../../../node/node_modules/protobufjs/minimal \
  -o .build/node/service-wire.js service-wire-v1.proto
python3 generate-rules.py js .build/node/rules.cjs
