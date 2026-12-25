#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

cd framework/languages/node
npm run generate:service-wire
# The SPI fixture imports the Redis provider at module load. The live host also imports NestJS.
if [[ ${1:?language required} == node ]]; then
  node node_modules/typescript/bin/tsc -b packages/framework-locations-redis packages/nestjs
fi
npm --prefix packages/framework-locations-etcd run build
node scripts/generate-service-wire.mjs --dist
