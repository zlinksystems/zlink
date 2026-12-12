#!/usr/bin/env bash
set -euo pipefail

dependencies=(build-essential cmake ninja-build libprotobuf-dev protobuf-compiler nlohmann-json3-dev
  clang-18 llvm-18-dev libclang-18-dev libclang-cpp18-dev)

# The Microsoft package source intermittently returns 403 on the hosted image.
if [[ "${RUNNER_ENVIRONMENT:-}" == github-hosted ]]; then
  { grep -l -r packages.microsoft.com /etc/apt/sources.list.d/ || true; } | xargs -r sudo rm -f
fi

time -p sudo apt-get update
time -p sudo apt-get --no-install-recommends install -y "${dependencies[@]}"
