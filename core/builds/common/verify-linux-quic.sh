#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

shared_library=${1:?Supply libzlink.so}
dependencies=$(LC_ALL=C readelf -d "$shared_library")
if grep -Eq 'NEEDED.*\[lib(ssl|crypto|msquic|zlinkquic)\.so([.]|\])' <<< "$dependencies"; then
    echo "Unexpected dynamic QUIC or OpenSSL dependency in $shared_library" >&2
    exit 1
fi

for library in "$@"; do
    symbols=$(LC_ALL=C nm --defined-only "$library")
    for symbol in MsQuicOpenVersion SSL_CTX_new OpenSSL_version; do
        if ! grep -Eq "[[:space:]][tT][[:space:]]${symbol}$" <<< "$symbols"; then
            echo "$library does not define $symbol" >&2
            exit 1
        fi
    done
done
echo "Verified Linux QUIC release: embedded MsQuic and OpenSSL in Core"
