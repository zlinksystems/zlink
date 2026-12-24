#!/usr/bin/env bash
# Diagnosis only.
#   build.sh deps | inputs | build | pack
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "${here}/../.." && pwd)"
out="${TRIAGE_OUT:?}"
cpp="${repo}/framework/languages/cpp"
preset=linux-ninja-release
build_dir="${cpp}/build/${preset}"
triplet=arm64-osx-zlink-triage
export VCPKG_INSTALLED_DIR="${repo}/.cache/framework-cpp/vcpkg-installed"
export ZLINK_LOCAL_PACKAGE_ROOT="${repo}/.artifacts/framework-cpp-ci"
mkdir -p "${out}"
cd "${repo}"

case "$1" in
  deps)
    # The runner's vcpkg may be older than the manifest's baseline.
    baseline="$(sed -n 's/^ *"builtin-baseline": "\([0-9a-f]*\)".*/\1/p' "${cpp}/vcpkg.json")"
    if ! git -C "${VCPKG_ROOT}" cat-file -e "${baseline}^{commit}" 2>/dev/null; then
      if [[ "$(git -C "${VCPKG_ROOT}" rev-parse --is-shallow-repository)" == true ]]; then
        git -C "${VCPKG_ROOT}" fetch --unshallow origin master
      else
        git -C "${VCPKG_ROOT}" fetch origin master
      fi
      git -C "${VCPKG_ROOT}" checkout --detach FETCH_HEAD
      "${VCPKG_ROOT}/bootstrap-vcpkg.sh" -disableMetrics
    fi
    mkdir -p "${VCPKG_ARCHIVE_DIR}"
    # etcd (gRPC) and PostgreSQL are left out: none of the tests here use them.
    VCPKG_BINARY_SOURCES="clear;files,${VCPKG_ARCHIVE_DIR},readwrite" \
      bash scripts/ci/vcpkg-install.sh \
        --x-manifest-root=framework/languages/cpp \
        --triplet="${triplet}" --host-triplet="${triplet}" \
        --overlay-triplets="${here}/triplets" \
        --x-install-root="${VCPKG_INSTALLED_DIR}" \
        --clean-after-build 2>&1 | tee "${out}/deps.log"
    ;;
  inputs)
    install="${ZLINK_LOCAL_PACKAGE_ROOT}/install"
    core_version="$(sed -n 's/^LIBZLINK_VERSION=//p' VERSION)"
    binding_version="$(sed -n 's/^ZLINK_BINDING_VERSION=//p' bindings/cpp/VERSION)"
    mkdir -p "${install}/zlink-core"
    core="$(bash scripts/local-package/core/fetch-release.sh --platform macos-arm64 --cache-dir "${RUNNER_TEMP}/core")"
    # A copy, not a link: the test machines only get this directory.
    cp -R "${core}" "${install}/zlink-core/${core_version}"
    core="${install}/zlink-core/${core_version}"
    cmake -S bindings/cpp -B "${RUNNER_TEMP}/zlink-cpp-build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_INSTALL_PREFIX="${install}/zlink-cpp/${binding_version}" \
      -DZLINK_CPP_CORE_PACKAGE_PREFIX="${core}" \
      -DZLINK_CPP_BUILD_TESTS=OFF -DZLINK_CPP_BUILD_SAMPLES=OFF
    cmake --build "${RUNNER_TEMP}/zlink-cpp-build" --parallel "${BUILD_PARALLEL}"
    cmake --install "${RUNNER_TEMP}/zlink-cpp-build"
    cmake -S core/udp -B "${RUNNER_TEMP}/udp-issuer-build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DBUILD_SHARED_LIBS=ON -DZLINK_UDP_CRYPTO=sodium -DCMAKE_INSTALL_PREFIX="${install}/zlink-udp-issuer"
    cmake --build "${RUNNER_TEMP}/udp-issuer-build" --target zlink_udp_issuer
    cmake --install "${RUNNER_TEMP}/udp-issuer-build"
    for library in "${core}"/lib/*.dylib "${install}"/zlink-udp-issuer/lib/*.dylib; do
      echo "== ${library}"
      otool -D "${library}" | tail -1
      otool -L "${library}"
    done | tee "${out}/install-names.txt"
    ;;
  build)
    rm -rf "${LIBCXX_COPY:?}"
    python3 "${here}/patch_libcxx.py" "$(xcrun --show-sdk-path)/usr/include/c++/v1" "${LIBCXX_COPY}"
    for copy in queue lane; do
      rm -rf "${LIBCXX_COPY}-${copy}"
      python3 "${here}/patch_libcxx.py" "$(xcrun --show-sdk-path)/usr/include/c++/v1" "${LIBCXX_COPY}-${copy}" "${copy}"
    done
    chmod +x "${here}/launcher.sh"
    cd "${cpp}"
    # -fexperimental-library: std::stop_token. The rest selects the switchable copy of libc++.
    cmake --preset "${preset}" \
      "-DCMAKE_CXX_FLAGS=-fexperimental-library -nostdinc++ -isystem ${LIBCXX_COPY}" \
      -DCMAKE_EXE_LINKER_FLAGS=-fexperimental-library \
      -DCMAKE_C_COMPILER_LAUNCHER=ccache "-DCMAKE_CXX_COMPILER_LAUNCHER=${here}/launcher.sh" \
      -DVCPKG_TARGET_TRIPLET="${triplet}" -DVCPKG_HOST_TRIPLET="${triplet}" \
      -DVCPKG_OVERLAY_TRIPLETS="${here}/triplets" \
      -DZLINK_FRAMEWORK_CPP_WITH_ETCD=OFF -DZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL=OFF \
      -DZLINK_FRAMEWORK_CPP_TEST_PROBES=ON -DZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=OFF \
      -DCMAKE_TOOLCHAIN_FILE="${repo}/.github/workflows/framework-cpp-system-toolchain.cmake" \
      -DZLINK_FRAMEWORK_CPP_BUILD_SAMPLES=OFF \
      -DZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE=OFF 2>&1 | tee "${out}/build.log"
    python3 "${here}/run_tests.py" targets >"${out}/targets.txt"
    cat "${out}/targets.txt"
    # shellcheck disable=SC2046
    ninja -C "${build_dir}" -j "${BUILD_PARALLEL}" -k 0 $(cat "${out}/targets.txt") 2>&1 | tee -a "${out}/build.log" \
      || echo "::warning::Some targets did not build"
    # After the build: ctest leaves the command out while its program is missing.
    ctest --preset "${preset}" --show-only=json-v1 >"${out}/tests.json"
    ccache -s | tee "${out}/ccache.txt"
    while read -r target; do
      [[ -e "${build_dir}/${target}" ]] || echo "${target}"
    done <"${out}/targets.txt" | tee "${out}/missing.txt"
    [[ "$(wc -l <"${out}/missing.txt")" -lt "$(wc -l <"${out}/targets.txt")" ]]
    ;;
  pack)
    # Programs, shared libraries and certificates, at the paths the test machines will use.
    {
      while read -r target; do
        if [[ -e "${build_dir}/${target}" ]]; then echo "${build_dir#"${repo}"/}/${target}"; fi
      done <"${out}/targets.txt"
      find "${build_dir#"${repo}"/}" -name '*.dylib' -o -name '*.so' -o -name '*.crt' -o -name '*.key' -o -name '*.pem'
      find .artifacts/framework-cpp-ci/install -name '*.dylib'
    } | LC_ALL=C sort -u >"${out}/packed.txt"
    tar -czf "${RUNNER_TEMP}/tests.tgz" -T "${out}/packed.txt"
    ls -l "${RUNNER_TEMP}/tests.tgz"
    ;;
esac
