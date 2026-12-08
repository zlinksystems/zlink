#!/bin/sh
# Build the arm64 client with the iPhoneOS SDK.
set -eu
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../../.." && pwd)"
OUT="${1:?out dir}"
shift

cmake -S "$ROOT/.github/workflows/udp-ios" -B "$OUT" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_SYSTEM_NAME=iOS -DCMAKE_OSX_ARCHITECTURES=arm64 -DCMAKE_OSX_SYSROOT=iphoneos \
    -DCMAKE_OSX_DEPLOYMENT_TARGET=13.0 -DCMAKE_XCODE_ATTRIBUTE_CODE_SIGNING_ALLOWED=NO \
    -DZLINK_UDP_DIR="$ROOT/core/udp"
cmake --build "$OUT" --target zlink_udp_client "$@"
