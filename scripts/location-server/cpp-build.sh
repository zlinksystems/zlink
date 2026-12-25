#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

# Use the same package layout, system toolchain and cached manifest as Framework C++.
version=$(sed -n 's/^LIBZLINK_VERSION=//p' VERSION)
prefix="$ZLINK_LOCAL_PACKAGE_ROOT/install/zlink-core/$version"
cmake -S core -B "$RUNNER_TEMP/location-core" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$prefix" -DENABLE_LTO=OFF \
  -DZLINK_BUILD_TESTS=OFF -DBUILD_TESTS=OFF -DBUILD_BENCHMARKS=OFF -DWITH_DOCS=OFF
cmake --build "$RUNNER_TEMP/location-core" --parallel 2 --target install
cmake -S core/udp -B "$RUNNER_TEMP/location-udp" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=ON -DZLINK_UDP_CRYPTO=openssl \
  -DCMAKE_INSTALL_PREFIX="$ZLINK_LOCAL_PACKAGE_ROOT/install/zlink-udp-issuer"
cmake --build "$RUNNER_TEMP/location-udp" --parallel 2 --target install
ZLINK_BINDING_BUILD_JOBS=2 bash scripts/ci/framework-cpp-build-binding.sh

cd framework/languages/cpp
cmake --preset linux-ninja-release \
  '-DVCPKG_MANIFEST_FEATURES=etcd;postgresql' \
  -DVCPKG_TARGET_TRIPLET="$ZLINK_VCPKG_TRIPLET" \
  -DVCPKG_HOST_TRIPLET="$ZLINK_VCPKG_HOST_TRIPLET" \
  -DVCPKG_OVERLAY_TRIPLETS="$PWD/cmake/vcpkg-triplets" \
  -DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON \
  -DZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL=ON \
  -DZLINK_FRAMEWORK_CPP_TEST_PROBES=ON \
  -DZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=OFF \
  -DCMAKE_TOOLCHAIN_FILE="$GITHUB_WORKSPACE/.github/workflows/framework-cpp-system-toolchain.cmake" \
  -DZLINK_FRAMEWORK_CPP_BUILD_SAMPLES=OFF \
  -DZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE=OFF
cmake --build --preset linux-ninja-release --parallel 2 --target \
  test_cpp_framework_locations_etcd test_cpp_framework_location_store_counters
