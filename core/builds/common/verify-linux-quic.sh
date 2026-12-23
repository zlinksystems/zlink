#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

# Usage: verify-linux-quic.sh <libzlink.so> [<libzlink.a>]
#        verify-linux-quic.sh --client <libzlink_quic_client.so> [<zlink_quic_client.h>]
#        The header defaults to include/ of the package that holds the library.
component=Core
required=(MsQuicOpenVersion SSL_CTX_new OpenSSL_version)
if [[ ${1:-} == --client ]]; then
    component=client
    required=(ngtcp2_conn_client_new_versioned SSL_CTX_new)
    shift
    header=${2:-$(dirname "${1:?Supply the shared library}")/../include/zlink_quic_client.h}
    set -- "$1"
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
    # The dynamic definitions are exactly the functions of the packaged header.
    declarations=$(tr '\n' ' ' < "$header" | sed 's@/\*[^*]*\*\+\([^/*][^*]*\*\+\)*/@@g')
    abi=$(grep -Eo 'zlink_quic_[A-Za-z0-9_]+ *\(' <<< "$declarations" | tr -d ' (' | LC_ALL=C sort -u)
    exports=$(LC_ALL=C nm -D --defined-only --format=posix "$shared_library")
    exports=$(awk '{ print $1 }' <<< "$exports" | LC_ALL=C sort -u)
    if ! diff -u --label "$header" --label "$shared_library" <(echo "$abi") <(echo "$exports") >&2; then
        echo "The exports of $shared_library differ from its header" >&2
        exit 1
    fi
    # OpenSSL and ngtcp2 are never looked up in another library.
    undefined=$(LC_ALL=C nm -D --undefined-only --format=posix "$shared_library")
    imports=$(grep -E '^(SSL_|TLS_|EVP_|CRYPTO_|OPENSSL_|ERR_|BIO_|X509_|ngtcp2_)' <<< "$undefined" || true)
    if [[ -n "$imports" ]]; then
        printf 'Unexpected dynamic imports in %s:\n%s\n' "$shared_library" "$imports" >&2
        exit 1
    fi
fi
echo "Verified Linux QUIC $component: $shared_library"
