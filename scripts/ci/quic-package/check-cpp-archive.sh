#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Check the QUIC client in a prebuilt C++ Framework archive. On Linux, also connect with it.
set -euo pipefail

# One argument: a workflow glob that matches no or several archives must fail.
[[ $# == 1 && -f $1 ]] || { echo "usage: $0 <one prebuilt C++ Framework archive>; got $#: $*" >&2; exit 2; }
archive=$1
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
unpacked=$(mktemp -d)
trap 'rm -rf -- "$unpacked"' EXIT
tar -xzf "$archive" -C "$unpacked"
prefix="$unpacked/$(basename "$archive" .tar.gz)"
[[ -d "$prefix" ]] || { echo "unexpected archive root in $archive" >&2; exit 1; }

test -s "$prefix/share/licenses/zlink_quic_client/NOTICE"
case "$archive" in
  *-linux-*)
    bash "$here/../../../core/builds/common/verify-linux-quic.sh" --client "$prefix/lib/libzlink_quic_client.so"
    bash "$here/run.sh" cpp "$prefix"
    ;;
  *-windows-x64.tar.gz)
    test -s "$prefix/bin/zlink_quic_client.dll"
    test -s "$prefix/lib/zlink_quic_client.lib"
    MSYS2_ARG_CONV_EXCL=/DEPENDENTS dumpbin /DEPENDENTS "$(cygpath -w "$prefix/bin/zlink_stream_connector.dll")" |
      grep -Fi 'zlink_quic_client.dll'
    ;;
  *-macos-arm64.tar.gz)
    # The connector has no macOS QUIC transport; the archive carries the library of the Core package.
    test -s "$prefix/lib/libzlink_quic_client.dylib"
    ;;
  *) echo "unsupported platform: $archive" >&2; exit 2 ;;
esac
echo "Checked the QUIC client in $(basename "$archive")"
