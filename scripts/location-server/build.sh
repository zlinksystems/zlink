#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Usage: build.sh [TARGET ...]
# Without a target it also checks the source and builds every target.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
cd "$root/framework/location-server"
export GOTOOLCHAIN=local CGO_ENABLED=0

case ${LOCATION_SERVER_VERSION:-dev} in
  *[!a-zA-Z0-9._+-]*) echo 'Version must contain only letters, digits, dots, underscores, plus signs or hyphens' >&2; exit 2 ;;
esac
targets=("$@")
if ((${#targets[@]} == 0)); then
  targets=(linux-x64 linux-arm64 win-x64 osx-arm64)
  unformatted=$(gofmt -l . "$root/scripts/location-server/"*.go)
  if [[ -n $unformatted ]]; then
    printf '%s\n' "$unformatted" >&2
    exit 1
  fi
  for os in linux windows darwin; do
    for arch in amd64 arm64; do
      GOOS=$os GOARCH=$arch go vet ./...
    done
  done
fi

dist="${LOCATION_DIST:-$root/dist}"
mkdir -p "$dist"
bash "$root/scripts/location-server/NOTICE.sh" "$dist/THIRD-PARTY-NOTICES.txt"
for name in "${targets[@]}"; do
  suffix=
  case $name in
    linux-x64) os=linux arch=amd64 ;;
    linux-arm64) os=linux arch=arm64 ;;
    win-x64) os=windows arch=amd64 suffix=.exe ;;
    osx-arm64) os=darwin arch=arm64 ;;
    *) echo "Unknown target $name" >&2; exit 2 ;;
  esac
  mkdir -p "$dist/$name"
  GOOS=$os GOARCH=$arch go build -trimpath -ldflags "-s -w -X main.version=${LOCATION_SERVER_VERSION:-dev}" \
    -o "$dist/$name/zlink-location$suffix" ./cmd/zlink-location
  cp "$root/framework/LICENSE" "$dist/$name/LICENSE"
  cp "$dist/THIRD-PARTY-NOTICES.txt" "$dist/$name/"
done
rm "$dist/THIRD-PARTY-NOTICES.txt"
