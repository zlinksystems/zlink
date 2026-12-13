#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
allowed='zlink_quic_client_close zlink_quic_client_connect zlink_quic_client_create zlink_quic_client_destroy zlink_quic_client_get_stats zlink_quic_client_poll zlink_quic_client_poll_packet zlink_quic_client_send zlink_quic_client_send_unreliable zlink_quic_client_wait zlink_quic_event_release'

if [[ ${1:-} == --macho ]]; then
  if [[ $# -ne 5 ]]; then
    echo "usage: $0 --macho <llvm-nm> <client-archive> <ABI-symbols> <rename-map>" >&2
    exit 2
  fi
  nm_tool=$2
  archive=$3
  header_symbols=$(sed -nE 's/^[[:alnum:]_ *]+(zlink_quic_(client_[[:alnum:]_]+|event_release))\(.*/\1/p' \
    "$(dirname "$0")/zlink_quic_client.h" | sort -u | tr '\n' ' ' | sed 's/ $//')
  if [[ "$(tr ' ' '\n' <<< "$allowed" | sort -u | tr '\n' ' ' | sed 's/ $//')" != "$header_symbols" ]]; then
    echo "iOS ABI allowlist in $0 does not match the public header" >&2
    exit 1
  fi
  macho_names() {
    "$nm_tool" -j "$@" "$archive" | awk 'NF && $0 !~ /:$/' | sort -u
  }
  allowed=$(sed 's/^/_/' "$4" | sort -u)
  names=$(macho_names -g --defined-only)
  if ! diff -u <(printf '%s\n' "$allowed") <(printf '%s\n' "$names"); then
    echo "unexpected external definitions in $archive" >&2
    exit 1
  fi

  definitions=$(macho_names --defined-only)
  undefined=$(macho_names -u)
  unprefixed=$(comm -12 <(awk '{print $1}' "$5" | sort -u) <(printf '%s\n' "$definitions"))
  unresolved=$(comm -12 <(tr ' ' '\n' < "$5" | sort -u) <(printf '%s\n' "$undefined"))
  if [[ -n "$unprefixed" || -n "$unresolved" ]]; then
    printf 'dependency definitions without a prefix in %s:\n%s\nunresolved dependency symbols:\n%s\n' \
      "$archive" "$unprefixed" "$unresolved" >&2
    exit 1
  fi
  # These live symbols prove that the TLS and QUIC implementations are in the archive.
  for symbol in _zlinkq_SSL_CTX_new _zlinkq_ngtcp2_conn_client_new_versioned; do
    if ! grep -Fxq "$symbol" <<< "$definitions"; then
      echo "missing isolated dependency definition $symbol in $archive" >&2
      exit 1
    fi
  done
  printf 'Mach-O ABI (%s):\n%s\n' "$archive" "$names"
  exit
fi
if [[ $# -ne 4 ]]; then
  echo "usage: $0 <nm> <client-archive> <client-shared-library> <openssl-libssl-archive>" >&2
  exit 2
fi
nm_tool=$1
archive=$2
shared_library=$3
openssl_ssl=$4
# Disconnect reasons are enum constants. Only the C ABI functions are exported.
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
    openssl_names=$("${nm_tool}" --defined-only -j "${openssl_ssl}")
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
