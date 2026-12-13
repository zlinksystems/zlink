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
    align = tolower($NF)
    if (align !~ /^0x[0-9a-f]+$/)
      bad = 1
    # Compare the hex digits without requiring GNU awk.
    sub(/^0x0*/, "", align)
    if (length(align) < 4 || (length(align) == 4 && align !~ /^[4-9a-f]/))
      bad = 1
  }
  END { exit (!loads || bad) }
' || { echo "Expected all LOAD segments in $2 to have alignment >= 0x4000" >&2; exit 1; }
