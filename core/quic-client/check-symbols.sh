#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
if [[ $# -ne 4 ]]; then
  echo "usage: $0 <nm> <client-archive> <client-shared-library> <openssl-libssl-archive>" >&2
  exit 2
fi
nm_tool=$1
archive=$2
shared_library=$3
openssl_ssl=$4
# Disconnect reasons are enum constants. Only the C ABI functions are exported.
allowed='zlink_quic_client_close zlink_quic_client_connect zlink_quic_client_create zlink_quic_client_destroy zlink_quic_client_get_stats zlink_quic_client_poll zlink_quic_client_poll_packet zlink_quic_client_send zlink_quic_client_send_unreliable zlink_quic_event_release'
check_allowlist() {
  local artifact=$1
  local names all_symbols full_names openssl_names candidate
  if [[ "${artifact}" == *.so ]]; then
    names=$("${nm_tool}" -D -g --defined-only "${artifact}" | awk '$1 ~ /^[[:xdigit:]]+$/ && NF >= 3 { print $NF }' | sort -u)
  else
    names=$("${nm_tool}" -g --defined-only "${artifact}" | awk '$1 ~ /^[[:xdigit:]]+$/ && NF >= 3 { print $NF }' | sort -u)
  fi
  all_symbols=$("${nm_tool}" -A "${artifact}")
  full_names=$(awk 'NF { print $NF }' <<< "${all_symbols}")
  if grep -iq 'MsQuic' <<< "${full_names}" ||
    grep -Eq '^(Quic|CxPlat)[A-Z]' <<< "${full_names}"; then
    echo "forbidden MsQuic symbol found in ${artifact}" >&2
    return 1
  fi

  # The shared module statically links libssl. Its QUIC TLS implementation
  # defines local quic_* symbols, which must come from the pinned archive.
  # Linux Debug emits local platform text in both libraries (r3-linux-abi-no-exception.log:98,129).
  openssl_names=
  if [[ "${artifact}" == *.so ]]; then
    openssl_names=$("${nm_tool}" --defined-only --just-symbols "${openssl_ssl}")
  fi
  while IFS= read -r candidate; do
    if ! grep -Fxq -- "${candidate}" <<< "${openssl_names}"; then
      echo "unexpected QUIC symbol in ${artifact}: ${candidate}" >&2
      return 1
    fi
  done < <(awk 'tolower($NF) ~ /^quic_/ && !($(NF-1) == "t" && $NF ~ /^quic_platform_/) {
    print $NF
  }' <<< "${all_symbols}" | sort -u)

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
