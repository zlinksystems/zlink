#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

shared_library=${1:?Supply libzlink.so}
dependencies=$(LC_ALL=C readelf -d "$shared_library")
while IFS= read -r dependency; do
    case "$dependency" in
        libc.so.6|libm.so.6|libpthread.so.0|libdl.so.2|ld-linux-x86-64.so.2|ld-linux-aarch64.so.1|\
        libstdc++.so.6|libgcc_s.so.1|libatomic.so.1) ;;
        *)
            echo "Unexpected ELF dependency $dependency in $shared_library" >&2
            exit 1
            ;;
    esac
done < <(sed -n 's/.*(NEEDED).*\[\([^]]*\)\].*/\1/p' <<< "$dependencies")

openssl_dir=$(LC_ALL=C strings "$shared_library" | sed -n '/^OPENSSLDIR: /p' | sort -u)
if [[ "$openssl_dir" != 'OPENSSLDIR: "/etc/ssl"' ]]; then
    printf 'Unexpected OpenSSL configuration directory in %s: %s\n' "$shared_library" "$openssl_dir" >&2
    exit 1
fi
echo "$openssl_dir"
modules_dir=$(LC_ALL=C strings "$shared_library" | sed -n '/^MODULESDIR: /p' | sort -u)
if [[ "$modules_dir" != 'MODULESDIR: "/etc/ssl/ossl-modules"' ]]; then
    printf 'Unexpected OpenSSL modules directory in %s: %s\n' "$shared_library" "$modules_dir" >&2
    exit 1
fi
engines_dir=$(LC_ALL=C strings "$shared_library" | sed -n '/^ENGINESDIR: /p' | sort -u)
if [[ "$engines_dir" != 'ENGINESDIR: "/etc/ssl/engines-3"' ]]; then
    printf 'Unexpected OpenSSL engines directory in %s: %s\n' "$shared_library" "$engines_dir" >&2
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
