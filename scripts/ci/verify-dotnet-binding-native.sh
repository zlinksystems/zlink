#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

# usage: verify-dotnet-binding-native.sh <Zlink.nupkg> <zlink_quic_client.h of the packed Core> <entry>...
package=${1:?Supply the Zlink NuGet package}
client_header=${2:?Supply zlink_quic_client.h of the packed Core}
shift 2
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
entries=$(unzip -Z1 "$package")
for entry in "$@"; do
  if ! grep -Fxq "$entry" <<< "$entries"; then
    echo "Missing $entry in $package" >&2
    exit 1
  fi
done
unzip -p "$package" runtimes/linux-x64/native/libzlink.so > "$work/libzlink.so"
unzip -p "$package" runtimes/linux-x64/native/libzlink_quic_client.so > "$work/libzlink_quic_client.so"
verify="$(dirname "${BASH_SOURCE[0]}")/../../core/builds/common/verify-linux-quic.sh"
bash "$verify" "$work/libzlink.so"
bash "$verify" --client "$work/libzlink_quic_client.so" "$client_header"
