#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail
export LC_ALL=C

if [[ $# -lt 4 ]]; then
  echo "usage: $0 <llvm-bin-dir> <output-dir> <client-archive> <dependency-archive>..." >&2
  exit 2
fi
llvm_bin=$1
out=$2
shift 2
client=$1
shift
nm="$llvm_bin/llvm-nm"
mkdir -p "$out"

# LLVM prints archive member headings even in symbols-only mode.
symbol_names() {
  "$nm" -j "$@" | awk 'NF && $0 !~ /:$/'
}

# Include inter-object dependency names (private externals, weak symbols and
# data) and named C/assembly locals. Compiler labels such as ltmp0 stay local.
symbol_names -g --defined-only "$@" | sort -u > "$out/external.txt"
symbol_names --defined-only "$@" | sort -u > "$out/definitions.txt"
symbol_names -u "$client" "$@" | sort -u > "$out/references.txt"
symbol_names "$client" "$@" | sort -u > "$out/input-names.txt"

# A local dependency name cannot also be an undefined SDK reference.
comm -23 "$out/definitions.txt" "$out/external.txt" | awk '/^_/' > "$out/local.txt"
comm -12 "$out/local.txt" "$out/references.txt" > "$out/ambiguous.txt"
if [[ -s "$out/ambiguous.txt" ]]; then
  echo "dependency-local names also appear as unresolved external references:" >&2
  cat "$out/ambiguous.txt" >&2
  exit 1
fi

sort -u "$out/external.txt" "$out/local.txt" | awk 'NF {
  if ($0 ~ /^_/) print $0, "_zlinkq_" substr($0, 2);
  else print $0, "zlinkq_" $0;
}' > "$out/rename.txt"
awk '{print $2}' "$out/rename.txt" | sort -u > "$out/prefixed.txt"
if [[ ! -s "$out/rename.txt" ]]; then
  echo "no Mach-O dependency definitions found" >&2
  exit 1
fi
collisions=$(comm -12 "$out/input-names.txt" "$out/prefixed.txt")
if [[ -n "$collisions" ]]; then
  printf 'prefixed names collide with existing Mach-O symbols:\n%s\n' "$collisions" >&2
  exit 1
fi

# Use the same mapping for both definitions and relocations. llvm-objcopy
# also updates each Darwin archive's symbol index.
for archive in "$client" "$@"; do
  "$llvm_bin/llvm-objcopy" --redefine-syms="$out/rename.txt" "$archive" "$out/$(basename "$archive")"
done
echo "Renamed $(wc -l < "$out/rename.txt" | tr -d ' ') Mach-O dependency names"
