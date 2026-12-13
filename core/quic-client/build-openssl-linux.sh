#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

source_dir=$(mktemp -d)
trap 'rm -rf -- "$source_dir"' EXIT
cd "$source_dir"
archive="openssl-${QUIC_OPENSSL_VERSION}.tar.gz"
if [[ -n ${QUIC_OPENSSL_ARCHIVE:-} ]]; then
  cp -- "$QUIC_OPENSSL_ARCHIVE" "$archive"
else
  curl --fail --silent --show-error --location --output "$archive" \
    "${QUIC_OPENSSL_URL}openssl-${QUIC_OPENSSL_VERSION}/$archive"
fi
printf '%s  %s\n' "$QUIC_OPENSSL_SHA256" "$archive" | sha256sum --check
tar -xzf "$archive" --strip-components=1
target=()
if [[ $# -ne 0 ]]; then
  if [[ $# -ne 2 || ! $1 =~ ^android-(arm64|x86_64)$ || ! $2 =~ ^[0-9]+$ ]]; then
    echo "usage: $0 [<android-arm64|android-x86_64> <api>]" >&2
    exit 2
  fi
  export PATH="${ANDROID_NDK_ROOT:?}/toolchains/llvm/prebuilt/linux-x86_64/bin:$PATH"
  target=("$1" "-D__ANDROID_API__=$2")
fi
./Configure "${target[@]}" no-shared no-tests -fPIC --prefix="$QUIC_OPENSSL_PREFIX" --libdir=lib
make -j4
make install_sw
