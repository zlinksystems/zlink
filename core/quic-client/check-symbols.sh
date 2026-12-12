#!/usr/bin/env bash
set -euo pipefail
if [[ $# -ne 3 ]]; then
  echo "usage: $0 <nm> <client-archive> <client-shared-library>" >&2
  exit 2
fi
nm_tool=$1
archive=$2
shared_library=$3
allowed='zlink_quic_client_create zlink_quic_client_destroy'
check_allowlist() {
  local artifact=$1
  local names
  local full_names
  if [[ "${artifact}" == *.so ]]; then
    names=$("${nm_tool}" -D -g --defined-only "${artifact}" | awk '$1 ~ /^[[:xdigit:]]+$/ && NF >= 3 { print $NF }' | sort -u)
  else
    names=$("${nm_tool}" -g --defined-only "${artifact}" | awk '$1 ~ /^[[:xdigit:]]+$/ && NF >= 3 { print $NF }' | sort -u)
  fi
  full_names=$("${nm_tool}" -A "${artifact}" | awk 'NF { print $NF }')
  if grep -Eiq 'MsQuic|(^|[^[:alnum:]_])quic_' <<< "${full_names}"; then
    echo "forbidden MsQuic/quic_ symbol found in ${artifact}" >&2
    return 1
  fi
  for required in $allowed; do
    grep -qx "${required}" <<< "${names}" || {
      echo "expected symbol missing from ${artifact}: ${required}" >&2
      return 1
    }
  done
  while IFS= read -r symbol; do
    [[ -z "${symbol}" ]] && continue
    case " ${allowed} " in
      *" ${symbol} "*) ;;
      *) echo "unexpected globally defined symbol in ${artifact}: ${symbol}" >&2; return 1 ;;
    esac
  done <<< "${names}"
}
check_allowlist "${archive}"
check_allowlist "${shared_library}"
echo "nm allowlist passed: ${archive}; ${shared_library}"
