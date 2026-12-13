#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

source_dir=$(mktemp -d)
trap 'rm -rf -- "$source_dir"' EXIT
cd "$source_dir"
archive="openssl-${QUIC_OPENSSL_VERSION}.tar.gz"
curl --fail --silent --show-error --location --output "$archive" \
  "${QUIC_OPENSSL_URL}openssl-${QUIC_OPENSSL_VERSION}/$archive"
printf '%s  %s\n' "$QUIC_OPENSSL_SHA256" "$archive" | sha256sum --check
tar -xzf "$archive" --strip-components=1
./Configure no-shared no-tests -fPIC --prefix="$QUIC_OPENSSL_PREFIX" --libdir=lib
make -j4
make install_sw
