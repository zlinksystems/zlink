#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail
if [[ $# != 2 ]]; then
  echo "usage: $0 <llvm-readelf> <android-elf>" >&2
  exit 2
fi
"$1" -lW "$2" | awk '
  $1 == "LOAD" {
    print
    ++loads
    if ($NF != "0x4000")
      bad = 1
  }
  END { exit (!loads || bad) }
' || { echo "Expected all LOAD segments in $2 to be aligned to 0x4000" >&2; exit 1; }
