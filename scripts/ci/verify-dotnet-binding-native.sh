#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

package=${1:?Supply the Zlink NuGet package}
shift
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
bash "$(dirname "${BASH_SOURCE[0]}")/../../core/builds/common/verify-linux-quic.sh" "$work/libzlink.so"
