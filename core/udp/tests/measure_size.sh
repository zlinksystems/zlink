#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail
src="$(cd "$(dirname "$0")/.." && pwd)"
build="${1:?pass output directory}"
mkdir -p "$build"
cc=${CC:-cc}
common=(-Os -ffunction-sections -fdata-sections -fno-asynchronous-unwind-tables -DNDEBUG -DNETCODE_ENABLE_TESTS=0 -DNETCODE_RELEASE)
external="$src/external"
inc=(-I"$external/yojimbo/netcode" -I"$external/yojimbo/sodium")
"$cc" "${common[@]}" "${inc[@]}" -c "$external/yojimbo/netcode/netcode.c" -o "$build/netcode.o"
"$cc" "${common[@]}" "${inc[@]}" -c "$src/tests/size_probe.c" -o "$build/size_probe.o"
"$cc" "${common[@]}" "${inc[@]}" -c "$src/tests/crypto_stubs.c" -o "$build/stubs.o"
"$cc" -static -Wl,--gc-sections "$build/netcode.o" "$build/size_probe.o" "$build/stubs.o" -lm -o "$build/baseline"
"$cc" "${common[@]}" "${inc[@]}" -c "$external/yojimbo/sodium/sodium.c" -o "$build/sodium.o"
"$cc" -static -Wl,--gc-sections "$build/netcode.o" "$build/size_probe.o" "$build/sodium.o" -lm -o "$build/sodium"
openssl_inc=(-I"$src/crypto/openssl")
"$cc" "${common[@]}" "${inc[@]}" "${openssl_inc[@]}" -c "$src/crypto/openssl/crypto.c" -o "$build/openssl_crypto.o"
"$cc" -static -Wl,--gc-sections "$build/netcode.o" "$build/size_probe.o" "$build/openssl_crypto.o" /usr/lib/x86_64-linux-gnu/libcrypto.a -ldl -pthread -lm -o "$build/openssl"
for bin in baseline sodium openssl; do strip "$build/$bin"; done
printf 'backend\tbytes\tincrease_vs_stub_baseline\n'
base=$(stat -c %s "$build/baseline")
printf 'baseline\t%s\t0\n' "$base"
for bin in sodium openssl; do
    bytes=$(stat -c %s "$build/$bin")
    printf '%s\t%s\t+%s\n' "$bin" "$bytes" "$((bytes-base))"
done
