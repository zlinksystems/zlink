#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
npm ci --ignore-scripts --no-audit --no-fund
mkdir -p .build
./node_modules/.bin/tsc --strict --skipLibCheck --target ES2022 --module commonjs \
  --outDir .build ../../../framework/runtime/wire/generated/node/service_wire_codec.generated.ts
cp ../generated/node/service_commands.js .build/
node --check harness.cjs
