#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

# Usage: verify-linux-quic.sh <libzlink.so> [<libzlink.a>]
#        verify-linux-quic.sh --client <libzlink_quic_client.so>
component=Core
required=(MsQuicOpenVersion SSL_CTX_new OpenSSL_version)
if [[ ${1:-} == --client ]]; then
    component=client
    required=(ngtcp2_conn_client_new_versioned SSL_CTX_new)
    shift
fi
shared_library=${1:?Supply the shared library}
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
    for symbol in "${required[@]}"; do
        if ! grep -Eq "[[:space:]][tT][[:space:]]${symbol}$" <<< "$symbols"; then
            echo "$library does not define $symbol" >&2
            exit 1
        fi
    done
done
if [[ $component == client ]]; then
    # The C ABI is the only dynamic definition, and OpenSSL is never looked up in another library.
    exports=$(LC_ALL=C nm -D --defined-only --format=posix "$shared_library" | awk '{ print $1 }')
    unexpected=$(grep -Ev '^zlink_quic_(client_[a-z_]+|event_release)$' <<< "$exports" || true)
    imports=$(LC_ALL=C nm -D --undefined-only --format=posix "$shared_library" |
        grep -E '^(SSL_|TLS_|EVP_|CRYPTO_|OPENSSL_|ERR_|BIO_|X509_|ngtcp2_)' || true)
    if [[ -n "$unexpected$imports" ]] || ! grep -Fxq zlink_quic_client_connect <<< "$exports"; then
        printf 'Unexpected dynamic symbols in %s\nexports:\n%s\nimports:\n%s\n' \
            "$shared_library" "$unexpected" "$imports" >&2
        exit 1
    fi
fi
echo "Verified Linux QUIC $component: $shared_library"
