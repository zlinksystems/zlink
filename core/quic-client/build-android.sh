#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

if [[ $# != 2 ]]; then
  echo "usage: ANDROID_NDK_ROOT=<Linux NDK r27c> $0 <build-dir> <package-dir>" >&2
  exit 2
fi
ndk=$(realpath "${ANDROID_NDK_ROOT:?Set ANDROID_NDK_ROOT to the Linux NDK r27c}")
if ! grep -Fxq 'Pkg.Revision = 27.2.12479018' "$ndk/source.properties"; then
  echo "Android QUIC client requires NDK r27c (27.2.12479018)" >&2
  exit 2
fi
tools="$ndk/toolchains/llvm/prebuilt/linux-x86_64/bin"
source_dir=$(cd -- "$(dirname -- "$0")" && pwd)
mkdir -p -- "$1" "$2"
build=$(realpath "$1")
package=$(realpath "$2")

# Match the Unity UDP client's Android API floor.
api=26
export ANDROID_NDK_ROOT="$ndk"
export QUIC_OPENSSL_VERSION=3.5.10
export QUIC_OPENSSL_SHA256=809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03
export QUIC_OPENSSL_URL="${QUIC_OPENSSL_URL:-https://github.com/openssl/openssl/releases/download/}"

for abi in arm64-v8a x86_64; do
  ssl_target=android-${abi/arm64-v8a/arm64}
  abi_build="$build/$abi"
  export QUIC_OPENSSL_PREFIX="$build/openssl-$abi-$api-$QUIC_OPENSSL_VERSION-$QUIC_OPENSSL_SHA256"
  start=$SECONDS
  if [[ ! -f "$QUIC_OPENSSL_PREFIX/.complete" ]]; then
    bash "$source_dir/build-openssl-linux.sh" "$ssl_target" "$api"
    touch "$QUIC_OPENSSL_PREFIX/.complete"
  fi
  echo "$abi OpenSSL: $((SECONDS - start)) s"

  start=$SECONDS
  cmake -S "$source_dir" -B "$abi_build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    "-DCMAKE_TOOLCHAIN_FILE=$ndk/build/cmake/android.toolchain.cmake" \
    "-DANDROID_ABI=$abi" "-DANDROID_PLATFORM=android-$api" \
    "-DZLINK_CLIENT_OPENSSL_ROOT=$QUIC_OPENSSL_PREFIX"
  cmake --build "$abi_build" --parallel 4
  cmake --install "$abi_build" --prefix "$package"
  ctest --test-dir "$abi_build" --show-only=json-v1 > "$package/tests/$abi/ctest.json"
  library="$package/lib/$abi/libzlink_quic_client.so"
  bash "$source_dir/check-android-alignment.sh" "$tools/llvm-readelf" "$library"
  bash "$source_dir/check-symbols.sh" "$tools/llvm-nm" "$abi_build/libzlink_quic_client.a" \
    "$library" "$QUIC_OPENSSL_PREFIX/lib/libssl.a"
  wc -c "$library"
  echo "$abi configure/build/package/checks: $((SECONDS - start)) s"
done
