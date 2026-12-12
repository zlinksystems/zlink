#!/usr/bin/env bash
set -euo pipefail

tooling=(clang-18 llvm-18-dev libclang-18-dev libclang-cpp18-dev)
options=()
case "$1" in
  full)
    dependencies=(build-essential cmake ninja-build git pkg-config curl openssl libssl-dev time)
    # Self-hosted runners share the apt cache and locks.
    mkdir -p "${APT_CACHE_DIR}"
    sudo install -d -o _apt -g root -m 0755 "${APT_CACHE_DIR}/partial"
    options=(-o "Dir::Cache::archives=${APT_CACHE_DIR}" -o APT::Keep-Downloaded-Packages=true
      -o Binary::apt::APT::Keep-Downloaded-Packages=true)
    ;;
  gate)
    dependencies=(build-essential cmake ninja-build libprotobuf-dev protobuf-compiler nlohmann-json3-dev)
    options=(--no-install-recommends)
    ;;
  *)
    echo "Usage: $0 {full|gate}" >&2
    exit 2
    ;;
esac

# The Microsoft package source intermittently returns 403 on the hosted image.
if [[ "${RUNNER_ENVIRONMENT:-}" == github-hosted ]]; then
  { grep -l -r packages.microsoft.com /etc/apt/sources.list.d/ || true; } | xargs -r sudo rm -f
fi

# Hold one host-wide lock across update and install for self-hosted runners.
(
  flock -w 900 9
  time -p sudo apt-get -o DPkg::Lock::Timeout=600 update
  time -p sudo apt-get -o DPkg::Lock::Timeout=600 "${options[@]}" \
    install -y "${dependencies[@]}" "${tooling[@]}"
) 9>/tmp/zlink-ci-apt.lock
