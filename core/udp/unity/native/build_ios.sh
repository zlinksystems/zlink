#!/bin/sh
# Build the arm64 client with the device SDK or set IOS_SDK=iphonesimulator.
# IOS_ARCH overrides the architecture (default arm64); an Intel macOS host runs only an x86_64 simulator.
set -eu
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="${1:?out dir}"
shift

cmake -S "$HERE" -B "$OUT" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_SYSTEM_NAME=iOS -DCMAKE_OSX_ARCHITECTURES="${IOS_ARCH:-arm64}" -DCMAKE_OSX_SYSROOT="${IOS_SDK:-iphoneos}" \
    -DCMAKE_OSX_DEPLOYMENT_TARGET=13.0 -DCMAKE_XCODE_ATTRIBUTE_CODE_SIGNING_ALLOWED=NO
cmake --build "$OUT" --target zlink_udp_client "$@"

symbols="$(nm -gUj "$OUT/libzlink_udp_client.a")"
printf '%s\n' "$symbols" | sed -n 's/^_\(zlink_udp_.*\)$/\1/p' | LC_ALL=C sort > "$OUT/zlink_udp_client.exports"
diff -u "$OUT/zlink_udp_client.symbols" "$OUT/zlink_udp_client.exports"
