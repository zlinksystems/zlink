#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

prefix=${1:?Supply the release artifact directory}
dependencies=$(LC_ALL=C readelf -d "$prefix/libzlink.so")
if grep -Eq 'NEEDED.*\[lib(ssl|crypto|msquic|zlinkquic)\.so([.]|\])' <<< "$dependencies"; then
    echo "Unexpected dynamic QUIC or OpenSSL dependency in $prefix/libzlink.so" >&2
    exit 1
fi

for library in "$prefix/libzlink.so" "$prefix/lib/libzlink.a"; do
    symbols=$(LC_ALL=C nm --defined-only "$library")
    for symbol in MsQuicOpenVersion SSL_CTX_new OpenSSL_version; do
        if ! grep -Eq "[[:space:]][tT][[:space:]]${symbol}$" <<< "$symbols"; then
            echo "$library does not define $symbol" >&2
            exit 1
        fi
    done
done
echo "Verified Linux QUIC release: embedded MsQuic and OpenSSL in shared and static Core"

if [[ $(basename "$prefix") == *linux-x64 ]]; then
    client="$prefix/share/zlink/client/libzlink.so"
    symbols=$(LC_ALL=C nm "$client")
    dependencies=$(LC_ALL=C readelf -d "$client")
    if grep -Eq 'MsQuic(OpenVersion|Close)|quic_listener' <<< "$symbols" ||
        grep -Eq 'NEEDED.*\[lib(msquic|zlinkquic)\.so([.]|\])' <<< "$dependencies"; then
        echo "Client Core must exclude the QUIC server: $client" >&2
        exit 1
    fi
    echo "Verified Linux client Core has no MsQuic or QUIC listener symbols"
fi
