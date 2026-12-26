#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

cd framework/languages/node
npm run generate:service-wire
# The live host imports NestJS in addition to the etcd Location Store provider.
if [[ ${1:?language required} == node ]]; then
  node node_modules/typescript/bin/tsc -b packages/nestjs
fi
npm --prefix packages/framework-locations-etcd run build
node scripts/generate-service-wire.mjs --dist
