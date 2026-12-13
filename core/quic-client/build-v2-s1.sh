#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

source_dir=$1
build_dir=$2
openssl_prefix=${3:-"$build_dir/openssl"}

if [[ $# == 2 ]]; then
  start=$SECONDS
  apt-get update
  DEBIAN_FRONTEND=noninteractive apt-get install -y \
    build-essential cmake curl libssl-dev ninja-build perl pkg-config
  echo "WSL dependencies: $((SECONDS - start)) s"

  start=$SECONDS
  QUIC_OPENSSL_PREFIX="$openssl_prefix" bash "$source_dir/core/quic-client/build-openssl-linux.sh"
  echo "WSL OpenSSL: $((SECONDS - start)) s"
else
  echo "Reusing WSL OpenSSL at $openssl_prefix"
fi

start=$SECONDS
cmake -S "$source_dir/core" -B "$build_dir/core" -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DENABLE_LTO=OFF -DZLINK_BUILD_TESTS=ON -DBUILD_TESTS=ON \
  -DBUILD_BENCHMARKS=OFF -DWITH_DOCS=OFF -DWITH_UDP=OFF \
  -DZLINK_WITH_QUIC_SERVER=ON -DZLINK_QUIC_OPENSSL_ROOT="$openssl_prefix"
cmake --build "$build_dir/core" --parallel 4 --target test_zlink_quic_v2_server
echo "WSL S1 fixture configure/build: $((SECONDS - start)) s"
