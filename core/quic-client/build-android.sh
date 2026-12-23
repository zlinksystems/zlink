#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

# The one owner of the pinned Android NDK inputs; CI downloads through
# --download-ndk instead of keeping its own URL or folder name.
ndk_release=r27c
ndk_revision=27.2.12479018
ndk_sha256=59c2f6dc96743b5daf5d1626684640b20a6bd2b1d85b13156b90333741bad5cc
ndk_url=https://dl.google.com/android/repository/android-ndk-$ndk_release-linux.zip

verify_ndk_archive() {
  printf '%s  %s\n' "$ndk_sha256" "$1" | sha256sum --check
}

if [[ $# == 2 && $1 == --download-ndk ]]; then
  mkdir -p -- "$2"
  archive="$2/android-ndk-$ndk_release-linux.zip"
  curl --fail --silent --show-error --location --output "$archive" "$ndk_url"
  verify_ndk_archive "$archive" >&2
  unzip -q "$archive" -d "$2"
  # Print the two values the build below expects, for the caller's environment.
  echo "ANDROID_NDK_ARCHIVE=$archive"
  echo "ANDROID_NDK_ROOT=$2/android-ndk-$ndk_release"
  exit
fi
if [[ $# != 2 ]]; then
  echo "usage: ANDROID_NDK_ARCHIVE=<NDK $ndk_release Linux zip> ANDROID_NDK_ROOT=<extracted NDK> $0 <build-dir> <package-dir>" >&2
  echo "       $0 --download-ndk <dir>   (prints ANDROID_NDK_ARCHIVE and ANDROID_NDK_ROOT)" >&2
  exit 2
fi
verify_ndk_archive "${ANDROID_NDK_ARCHIVE:?Set ANDROID_NDK_ARCHIVE to the Linux NDK $ndk_release zip}"
ndk=$(realpath "${ANDROID_NDK_ROOT:?Set ANDROID_NDK_ROOT to the Linux NDK $ndk_release}")
if ! grep -Fxq "Pkg.Revision = $ndk_revision" "$ndk/source.properties"; then
  echo "Android QUIC client requires NDK $ndk_release ($ndk_revision)" >&2
  exit 2
fi
tools="$ndk/toolchains/llvm/prebuilt/linux-x86_64/bin"
source_dir=$(cd -- "$(dirname -- "$0")" && pwd)
mkdir -p -- "$1" "$2"
build=$(realpath "$1")
package=$(realpath "$2")

api=26
export ANDROID_NDK_ROOT="$ndk"
openssl_builder="$source_dir/build-openssl-linux.sh"
openssl_inputs=$(env -u QUIC_OPENSSL_VERSION -u QUIC_OPENSSL_SHA256 bash "$openssl_builder" --print-inputs)
mapfile -t openssl_env <<< "$openssl_inputs"
export "${openssl_env[@]}"

for abi in arm64-v8a x86_64; do
  ssl_target=android-${abi/arm64-v8a/arm64}
  abi_build="$build/$abi"
  export QUIC_OPENSSL_PREFIX="$build/openssl-$abi-$api-$QUIC_OPENSSL_VERSION-$QUIC_OPENSSL_SHA256"
  start=$SECONDS
  openssldir="$QUIC_OPENSSL_PREFIX/ssl"
  if [[ ! -f "$QUIC_OPENSSL_PREFIX/.complete" ]] ||
     [[ $(< "$QUIC_OPENSSL_PREFIX/.complete") != "$openssldir" ]]; then
    bash "$openssl_builder" "$ssl_target" "$api"
    printf '%s\n' "$openssldir" > "$QUIC_OPENSSL_PREFIX/.complete"
  fi
  echo "$abi OpenSSL: $((SECONDS - start)) s"

  start=$SECONDS
  cmake -S "$source_dir" -B "$abi_build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    "-DCMAKE_TOOLCHAIN_FILE=$ndk/build/cmake/android.toolchain.cmake" \
    "-DANDROID_ABI=$abi" "-DANDROID_PLATFORM=android-$api" \
    "-DZLINK_CLIENT_OPENSSL_ROOT=$QUIC_OPENSSL_PREFIX" \
    "-DZLINK_CLIENT_OPENSSL_VERSION=$QUIC_OPENSSL_VERSION"
  cmake --build "$abi_build" --parallel 4
  cmake --install "$abi_build" --prefix "$package"
  tests="$package/tests/$abi"
  test_count=$(LC_ALL=C ctest --test-dir "$abi_build" -N | awk '/^Total Tests: / { print $3 }')
  if [[ ! $test_count =~ ^[1-9][0-9]*$ ]]; then
    echo "No Android CTest cases registered for $abi" >&2
    exit 1
  fi
  printf '%s\n' "$test_count" > "$tests/ctest.count"
  ctest --test-dir "$abi_build" --show-only=json-v1 > "$tests/ctest.json"
  echo "$abi CTest cases: $test_count"
  library="$package/lib/$abi/libzlink_quic_client.so"
  for elf in "$library" "$tests/"*; do
    case "$elf" in
      "$tests/ca.crt"|"$tests/ctest.count"|"$tests/ctest.json") continue ;;
    esac
    echo "Checking LOAD alignment: $elf"
    bash "$source_dir/check-android-alignment.sh" "$tools/llvm-readelf" "$elf"
  done
  bash "$source_dir/check-symbols.sh" "$tools/llvm-nm" "$abi_build/libzlink_quic_client.a" \
    "$library" "$QUIC_OPENSSL_PREFIX/lib/libssl.a"
  wc -c "$library"
  echo "$abi configure/build/package/checks: $((SECONDS - start)) s"
done
