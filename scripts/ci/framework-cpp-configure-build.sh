#!/usr/bin/env bash
set -euo pipefail
rss_log="${RUNNER_TEMP}/framework-cpp-tu-rss.tsv"
# CI passes sccache in ZLINK_SCCACHE_LAUNCHER; local pre-pr passes ccache (or nothing)
# in ZLINK_COMPILER_LAUNCHER, chosen once by scripts/dev/pre-pr.py.
launcher="${ZLINK_SCCACHE_LAUNCHER:-${ZLINK_COMPILER_LAUNCHER:-}}"
cxx_launcher="${launcher}"
: > "${rss_log}"
# sccache runs the compiler in its server process, outside GNU time's process
# tree, so compile RSS is recorded only for builds without sccache. ccache runs the
# compiler as its child, so GNU time still sees it: wrap ccache with the TU launcher.
if [[ -n "${ZLINK_SCCACHE_LAUNCHER:-}" ]]; then
  echo "C++ compile RSS is not recorded: sccache runs the compiler outside the launcher."
elif [[ -x /usr/bin/time ]]; then
  cxx_launcher="bash;${GITHUB_WORKSPACE}/scripts/ci/framework-cpp-tu-launcher.sh;${rss_log}${launcher:+;${launcher}}"
else
  echo "::warning::C++ compile RSS recording requires GNU time."
fi

cmake --preset linux-ninja-release \
  "-DVCPKG_MANIFEST_FEATURES=etcd;postgresql" \
  -DVCPKG_TARGET_TRIPLET="${ZLINK_VCPKG_TRIPLET}" \
  -DVCPKG_HOST_TRIPLET="${ZLINK_VCPKG_TRIPLET}" \
  -DVCPKG_OVERLAY_TRIPLETS="${GITHUB_WORKSPACE}/framework/languages/cpp/cmake/vcpkg-triplets" \
  -DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON \
  -DZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL=ON \
  -DZLINK_FRAMEWORK_CPP_TEST_PROBES=ON \
  -DZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=OFF \
  -DCMAKE_C_COMPILER_LAUNCHER="${launcher}" \
  -DCMAKE_CXX_COMPILER_LAUNCHER="${cxx_launcher}" \
  -DCMAKE_TOOLCHAIN_FILE="${GITHUB_WORKSPACE}/.github/workflows/framework-cpp-system-toolchain.cmake" \
  -DZLINK_FRAMEWORK_CPP_BUILD_SAMPLES=OFF \
  -DZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE=OFF
cmake --build --preset linux-ninja-release --parallel "${BUILD_PARALLEL:-2}" --target zlink_cpp_framework_tests zlink_cpp_framework_allocation_tests test_cpp_framework_manual_ingress_wait test_cpp_framework_client_receive_pressure test_cpp_framework_receive_allocations test_cpp_framework_idle_receive_cost test_cpp_framework_receive_record test_cpp_framework_receive_role_completion test_cpp_framework_receive_role_handoff test_cpp_framework_mailbox_owner_dispatch test_cpp_framework_request_native_counts test_cpp_framework_request_call_allocations test_cpp_framework_operation_registry zlink_cpp_framework_mesh_node_vertical_test test_cpp_framework_raw_route_port_contract test_cpp_framework_close_failure -- -k 0
case "${launcher}" in
  sccache) sccache --show-stats ;;
  ccache) ccache -s ;;
esac
