#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Usage: image.sh TAG [PLATFORM DIST]
# Builds the server image. Without PLATFORM and DIST it first builds the server for this computer.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
tag=${1:?tag required}
context=$(mktemp -d)
trap 'rm -rf "$context"' EXIT
if (($# == 1)); then
  case $(uname -m) in
    x86_64) platform=linux/amd64 target=linux-x64 ;;
    aarch64 | arm64) platform=linux/arm64 target=linux-arm64 ;;
    *) echo "No server for $(uname -m)" >&2; exit 2 ;;
  esac
  LOCATION_DIST="$context/dist" bash "$root/scripts/location-server/build.sh" "$target"
  dist="$context/dist/$target"
else
  platform=$2
  dist=${3:?artifact directory required}
fi
mkdir -p "$context/image/data"
cp "$dist/zlink-location" "$dist/LICENSE" "$dist/THIRD-PARTY-NOTICES.txt" "$context/image/"
install -m 0644 "$root/scripts/location-server/location.json" "$context/image/"
docker build --platform "$platform" -t "$tag" -f "$root/scripts/location-server/Dockerfile" "$context/image"
