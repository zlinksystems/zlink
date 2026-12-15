#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

QUIC_OPENSSL_VERSION=${QUIC_OPENSSL_VERSION:-3.5.10}
QUIC_OPENSSL_SHA256=${QUIC_OPENSSL_SHA256:-809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03}
QUIC_OPENSSL_WINDOWS_FLAGS="VC-WIN64A no-shared no-tests no-asm -MD --libdir=lib"
QUIC_OPENSSL_LINUX_DIR=/etc/ssl
QUIC_OPENSSL_WINDOWS_DIR="C:/Program Files/Common Files/SSL"
QUIC_OPENSSL_URL=${QUIC_OPENSSL_URL:-https://github.com/openssl/openssl/releases/download/}
if [[ $# == 1 && $1 == --print-inputs ]]; then
  printf 'QUIC_OPENSSL_VERSION=%s\nQUIC_OPENSSL_SHA256=%s\nQUIC_OPENSSL_URL=%s\nQUIC_OPENSSL_WINDOWS_FLAGS=%s\n' \
    "$QUIC_OPENSSL_VERSION" "$QUIC_OPENSSL_SHA256" "$QUIC_OPENSSL_URL" "$QUIC_OPENSSL_WINDOWS_FLAGS"
  printf 'QUIC_OPENSSL_LINUX_DIR=%s\nQUIC_OPENSSL_WINDOWS_DIR=%s\n' \
    "$QUIC_OPENSSL_LINUX_DIR" "$QUIC_OPENSSL_WINDOWS_DIR"
  exit
fi

download_openssl() {
  local destination=$1 archive="openssl-${QUIC_OPENSSL_VERSION}.tar.gz" digest
  if [[ -n ${QUIC_OPENSSL_ARCHIVE:-} ]]; then
    cp -- "$QUIC_OPENSSL_ARCHIVE" "$destination"
  else
    curl --fail --silent --show-error --location --output "$destination" \
      "${QUIC_OPENSSL_URL}openssl-${QUIC_OPENSSL_VERSION}/$archive"
  fi
  if command -v sha256sum >/dev/null; then
    digest=$(sha256sum < "$destination")
  else
    digest=$(shasum -a 256 < "$destination")
  fi
  if [[ ${digest%% *} != "$QUIC_OPENSSL_SHA256" ]]; then
    echo "OpenSSL SHA-256 mismatch for $destination: ${digest%% *}" >&2
    return 1
  fi
  echo "Verified $archive SHA-256 $QUIC_OPENSSL_SHA256"
}

if [[ $# == 2 && $1 == --download ]]; then
  download_openssl "$2"
  exit
fi

source_dir=$(mktemp -d)
trap 'rm -rf -- "$source_dir"' EXIT
archive="$source_dir/openssl.tar.gz"
download_openssl "$archive"
cd "$source_dir"
tar -xzf "$archive" --strip-components=1
target=()
openssldir=$QUIC_OPENSSL_LINUX_DIR
if [[ $# -ne 0 ]]; then
  if [[ $# -ne 2 || ! $1 =~ ^android-(arm64|x86_64)$ || ! $2 =~ ^[0-9]+$ ]]; then
    echo "usage: $0 [--print-inputs | --download <archive> | <android-arm64|android-x86_64> <api>]" >&2
    exit 2
  fi
  export PATH="${ANDROID_NDK_ROOT:?}/toolchains/llvm/prebuilt/linux-x86_64/bin:$PATH"
  target=("$1" "-D__ANDROID_API__=$2")
  openssldir="$QUIC_OPENSSL_PREFIX/ssl"
fi
./Configure "${target[@]}" no-shared no-tests -fPIC --prefix="$QUIC_OPENSSL_PREFIX" \
  --openssldir="$openssldir" --libdir=lib
make -j4
make install_sw
