#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cpp_root="${repo_root}/framework/languages/cpp"
source_file="${cpp_root}/tests/Zlink.Framework.ContractTests/test_cpp_framework_source_scan_gate.cpp"
compiler="${CXX:-c++}"

if [[ ! -f "${source_file}" ]]; then
  echo "missing source scan gate source: ${source_file}" >&2
  exit 1
fi

tmp_dir="$(mktemp -d)"
cleanup() {
  rm -rf "${tmp_dir}"
}
trap cleanup EXIT

binary="${tmp_dir}/test_cpp_framework_source_scan_gate"
"${compiler}" -std=c++20 -O2 \
  -U_GLIBCXX_DEBUG -U_GLIBCXX_DEBUG_PEDANTIC -U_GLIBCXX_ASSERTIONS \
  "${source_file}" \
  -o "${binary}"

ZLINK_CPP_SOURCE_ROOT="${cpp_root}" "${binary}"
