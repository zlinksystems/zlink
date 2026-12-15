#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

if [[ $# != 4 ]]; then
    echo "usage: build.sh quic|yojimbo ABS_WORKTREE ABS_BUILD_ROOT ABS_OPENSSL" >&2
    exit 64
fi
system=$1 tree=$2 build=$3 openssl=$4
[[ $tree == /* && $build == /* && $openssl == /* ]]
source_dir=$(dirname "$(realpath "$0")")
target_dir="$tree/core/tests/perf/q85_harness"
mkdir -p "$target_dir" "$build/bin/$system"
available=$(free -g | awk '/^Mem:/ {print $7}')
free -g
if (( available < 8 )); then
    echo "Need at least 8 GiB available to start a C++ build" >&2
    exit 1
fi
export CMAKE_BUILD_PARALLEL_LEVEL=5
case $system in
    quic) quic=ON; udp=OFF ;;
    yojimbo)
        quic=OFF; udp=ON
        cp "$source_dir"/{CMakeLists.txt,endpoint.hpp,stream_packet.hpp,load.cpp,server.cpp,client.cpp} "$target_dir/"
        ;;
    *) exit 64 ;;
esac

set -x
taskset -c 8-31 cmake -S "$tree/core" -B "$build/build-$system" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release -DENABLE_LTO=OFF -DZLINK_BUILD_TESTS=OFF \
    -DBUILD_TESTS=OFF -DBUILD_BENCHMARKS=OFF -DWITH_DOCS=OFF \
    -DWITH_UDP="$udp" -DZLINK_WITH_QUIC_SERVER="$quic" -DZLINK_QUIC_OPENSSL_ROOT="$openssl"
taskset -c 8-31 cmake --build "$build/build-$system" -j5 --target libzlink
taskset -c 8-31 cmake -S "$target_dir" -B "$build/harness-$system" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release -DQ85_QUIC="$quic" \
    -DQ85_CORE_LIBRARY="$build/build-$system/lib/libzlink.so" \
    -DZLINK_CLIENT_OPENSSL_ROOT="$openssl" -DZLINK_UDP_CRYPTO=sodium
taskset -c 8-31 cmake --build "$build/harness-$system" -j5 --target q85_server q85_client

cp "$build/harness-$system"/{q85_server,q85_client} "$build/bin/$system/"
cp -L "$build/build-$system/lib/libzlink.so.0" "$build/bin/$system/"
git -C "$tree" rev-parse HEAD > "$build/bin/$system/source-sha"
