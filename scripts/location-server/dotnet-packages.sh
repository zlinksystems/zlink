#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

packages="$RUNNER_TEMP/zlink-local-packages/nuget"
mkdir -p "$packages"
cp "$RUNNER_TEMP"/zlink-dotnet-binding/Zlink.*.nupkg "$packages/"
bash scripts/ci/framework-dotnet-prepare-packages.sh "${1:?binding artifact required}"
