#!/usr/bin/env bash
# 임시 도구다. main에 합치지 않는다. 이 가지의 framework-cpp.yml과 framework-java.yml만 부른다.
#
#   probe.sh cpp-deps                 vcpkg 의존성을 만든다
#   probe.sh cpp-inputs <platform>    배포된 Core를 받고 C++ binding과 UDP issuer를 만든다
#   probe.sh cpp-build                Framework C++의 시험을 만든다. 컴파일 오류가 있어도 끝까지 간다
#   probe.sh cpp-test                 만들어진 시험을 돌린다
#   probe.sh java-binding <core>      checkout의 Java binding을 로컬 Maven 저장소에 넣는다
#   probe.sh java-test                Java·Kotlin 시험 task를 모두 돌린다
#
# 결과는 PROBE_OUT에 쌓이고 summary.py가 표로 만든다. 시험의 성공·실패로는 끝내지 않는다.
# macOS의 기본 bash 3.2에서도 돈다: mapfile, 빈 배열의 "${a[@]}", GNU 전용 옵션을 쓰지 않는다.
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
out="${PROBE_OUT:?PROBE_OUT is required}"
cpp="${repo}/framework/languages/cpp"
# 이름은 linux지만 preset에 OS 조건이 없어(condition: true) macOS에서도 쓸 수 있다.
preset=linux-ninja-release
cpp_build_dir="${cpp}/build/${preset}"
mkdir -p "${out}"
cd "${repo}"

stage="${1:-}"
# 열: 단계, 시작 또는 끝난 코드, 시각. 끝이 없으면 도중에 강제로 끝난 것이다.
printf '%s\tstart\t%s\n' "${stage}" "$(date +%s)" >>"${out}/times.tsv"
trap 'printf "%s\t%s\t%s\n" "${stage}" "$?" "$(date +%s)" >>"${out}/times.tsv"' EXIT

vcpkg_git() { git -c safe.directory='*' -C "${VCPKG_ROOT}" "$@"; }

cpp_deps() {
  local baseline features feature
  local -a args
  # 기계의 vcpkg가 manifest의 baseline보다 오래됐으면 판을 찾지 못한다.
  baseline="$(sed -n 's/^ *"builtin-baseline": "\([0-9a-f]*\)".*/\1/p' "${cpp}/vcpkg.json")"
  if ! vcpkg_git cat-file -e "${baseline}^{commit}" 2>/dev/null; then
    if [[ "$(vcpkg_git rev-parse --is-shallow-repository)" == true ]]; then
      vcpkg_git fetch --unshallow origin master
    else
      vcpkg_git fetch origin master
    fi
    vcpkg_git checkout --detach FETCH_HEAD
    "${VCPKG_ROOT}/bootstrap-vcpkg.sh" -disableMetrics
  fi
  "${VCPKG_ROOT}/vcpkg" version | sed -n 1p

  # gRPC나 libpq가 이 플랫폼에서 안 만들어지면 그것만 빼고 나머지 시험을 돌린다. 뺀 것은 요약에 적는다.
  mkdir -p "${VCPKG_ARCHIVE_DIR}"
  for features in "etcd postgresql" "etcd" "postgresql" ""; do
    args=()
    for feature in ${features}; do args+=("--x-feature=${feature}"); done
    # 옵션은 scripts/ci/framework-cpp-vcpkg.sh install과 같다.
    if VCPKG_BINARY_SOURCES="clear;files,${VCPKG_ARCHIVE_DIR},readwrite" \
      bash scripts/ci/vcpkg-install.sh \
        --x-manifest-root=framework/languages/cpp \
        ${args[@]+"${args[@]}"} \
        --triplet="${ZLINK_VCPKG_TRIPLET}" \
        --host-triplet="${ZLINK_VCPKG_TRIPLET}" \
        --overlay-triplets="${VCPKG_OVERLAY_TRIPLETS}" \
        --x-install-root="${VCPKG_INSTALLED_DIR}" \
        --clean-after-build 2>&1 | tee -a "${out}/deps.log"; then
      printf '%s\n' "${features}" >"${out}/features"
      return 0
    fi
    echo "::warning::vcpkg install failed with features [${features}]"
  done
  return 1
}

cpp_inputs() {
  local platform="$1" core_prefix core_version binding_version install crypto=openssl
  install="${ZLINK_LOCAL_PACKAGE_ROOT}/install"
  core_version="$(sed -n 's/^LIBZLINK_VERSION=//p' VERSION)"
  binding_version="$(sed -n 's/^ZLINK_BINDING_VERSION=//p' bindings/cpp/VERSION)"
  mkdir -p "${install}/zlink-core"
  # framework-release.yml의 prebuilt-cpp job과 같다. CMake가 기본으로 찾는 자리에 둔다.
  core_prefix="$(bash scripts/local-package/core/fetch-release.sh \
    --platform "${platform}" --cache-dir "${RUNNER_TEMP}/core")"
  ln -s "${core_prefix}" "${install}/zlink-core/${core_version}"
  cmake -S bindings/cpp -B "${RUNNER_TEMP}/zlink-cpp-build" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="${install}/zlink-cpp/${binding_version}" \
    -DZLINK_CPP_CORE_PACKAGE_PREFIX="${core_prefix}" \
    -DZLINK_CPP_BUILD_TESTS=OFF \
    -DZLINK_CPP_BUILD_SAMPLES=OFF
  cmake --build "${RUNNER_TEMP}/zlink-cpp-build" --parallel "${BUILD_PARALLEL}"
  cmake --install "${RUNNER_TEMP}/zlink-cpp-build"

  # .github/actions/udp-issuer는 macOS에서 install name을 @loader_path로 둔다. 묶음에는 맞지만
  # 시험 실행 파일은 자기 옆에서 issuer를 찾다가 시작도 못 한다. 기본값(@rpath)으로 만든다.
  if [[ "${platform}" == macos-* ]]; then crypto=sodium; fi
  cmake -S core/udp -B "${RUNNER_TEMP}/udp-issuer-build" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=ON -DZLINK_UDP_CRYPTO="${crypto}" \
    -DCMAKE_INSTALL_PREFIX="${install}/zlink-udp-issuer"
  cmake --build "${RUNNER_TEMP}/udp-issuer-build" --target zlink_udp_issuer
  cmake --install "${RUNNER_TEMP}/udp-issuer-build"
}

cpp_build() {
  local features etcd=OFF postgresql=OFF
  features="$(cat "${out}/features")"
  case " ${features} " in *" etcd "*) etcd=ON ;; esac
  case " ${features} " in *" postgresql "*) postgresql=ON ;; esac
  local -a flags=()
  # CMakeLists.txt는 묶음(ZLINK_FRAMEWORK_CPP_SHARED)을 만들 때만 이 옵션을 준다. 없으면 std::stop_token이 없다.
  if [[ "$(uname -s)" == Darwin ]]; then
    flags=(-DCMAKE_CXX_FLAGS=-fexperimental-library -DCMAKE_EXE_LINKER_FLAGS=-fexperimental-library)
  fi
  cd "${cpp}"
  # 옵션은 scripts/ci/framework-cpp-configure-build.sh와 같다. compiler cache만 뺐다.
  cmake --preset "${preset}" ${flags[@]+"${flags[@]}"} \
    "-DVCPKG_MANIFEST_FEATURES=${features// /;}" \
    -DVCPKG_TARGET_TRIPLET="${ZLINK_VCPKG_TRIPLET}" \
    -DVCPKG_HOST_TRIPLET="${ZLINK_VCPKG_TRIPLET}" \
    -DVCPKG_OVERLAY_TRIPLETS="${VCPKG_OVERLAY_TRIPLETS}" \
    -DZLINK_FRAMEWORK_CPP_WITH_ETCD="${etcd}" \
    -DZLINK_FRAMEWORK_CPP_WITH_POSTGRESQL="${postgresql}" \
    -DZLINK_FRAMEWORK_CPP_TEST_PROBES=ON \
    -DZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=OFF \
    -DCMAKE_TOOLCHAIN_FILE="${repo}/.github/workflows/framework-cpp-system-toolchain.cmake" \
    -DZLINK_FRAMEWORK_CPP_BUILD_SAMPLES=OFF \
    -DZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE=OFF 2>&1 | tee "${out}/build.log"
  cmake --build --preset "${preset}" --parallel "${BUILD_PARALLEL}" --target test_cpp_framework_raw_route_port_contract test_cpp_framework_location_runtime test_cpp_framework_store_location_resolvers -- -k 0 2>&1 | tee -a "${out}/build.log" \
    || echo "::warning::Some C++ targets did not build; the summary names them"
}

# 만들어진 실행 파일의 수와, 기본 빌드에 남아 있는 것(다시 부르면 링크할 것)의 이름.
count_executables() {
  local file built=0
  ninja -C "${cpp_build_dir}" -n -k 0 \
    | sed -nE 's/^\[[0-9]+\/[0-9]+\] Linking (C|CXX) executable (.*)$/\2/p' | LC_ALL=C sort -u >"${out}/missing-executables.txt"
  while IFS= read -r file; do
    if [[ -e "${cpp_build_dir}/${file}" ]]; then built=$((built + 1)); fi
  done < <(ninja -C "${cpp_build_dir}" -t targets all | sed -nE 's/^(.*): (C|CXX)_EXECUTABLE_LINKER__.*$/\1/p')
  echo "${built}" >"${out}/built-executables"
}

run_ctest_set() {
  local name="$1"
  shift
  ctest --preset "${preset}" -N "$@" >"${out}/registered-${name}.txt"
  # -V: 통과한 시험이 안에서 건너뛴 것도 로그에 남는다. JUnit 파일은 끝나야 써지므로 쓰지 않는다.
  { ctest --preset "${preset}" --no-tests=error -V "$@" 2>&1 || true; } \
    | tee "${out}/ctest-${name}.log" | { grep --line-buffered -E '^ *[0-9]+/[0-9]+ Test +#' || true; }
}

cpp_test() {
  local extra limit
  count_executables
  # 따로 고른 시험의 목록은 framework-cpp-test.sh가 갖고 있다. 사본을 두지 않는다.
  extra="$(sed -n "s/^run_set -R '\(.*\)'\$/\1/p" scripts/ci/framework-cpp-test.sh)"
  [[ -n "${extra}" && "$(printf '%s\n' "${extra}" | wc -l)" -eq 1 ]] || {
    echo "cannot read the extra test set from framework-cpp-test.sh" >&2
    return 1
  }
  # macOS의 기본값은 256이다. 여러 host를 띄우는 시험이 제품과 상관없이 막히지 않게 한다.
  limit="$(ulimit -n)"
  if [[ "${limit}" != unlimited && "${limit}" -lt 10240 ]]; then ulimit -S -n 10240 || true; fi
  echo "open file limit: ${limit} -> $(ulimit -n)"
  cd "${cpp}"
  run_ctest_set unit-contract -R '^test_cpp_framework_(raw_route_port_contract|location_runtime|store_location_resolvers)$' --repeat until-fail:20
}

core_library() {
  case "$(uname -s)" in
    Darwin) printf '%s/lib/libzlink.dylib\n' "$1" ;;
    *) printf '%s/lib/libzlink.so\n' "$1" ;;
  esac
}

java_binding() {
  local core_prefix="$1" version staged
  core_library "${core_prefix}" >"${out}/core-library"
  if [[ "$(uname -s)" == Darwin ]]; then
    # build-wsl.sh와 bindings/java/build.gradle은 Core를 Linux 파일 이름으로만 찾는다. 같은 dylib를
    # 그 이름으로도 둔 사본을 준다. JAR에 든 것은 쓰지 않고 시험은 ZLINK_LIBRARY_PATH의 것을 읽는다.
    version="$(sed -n 's/^LIBZLINK_VERSION=//p' VERSION)"
    staged="${RUNNER_TEMP}/java-core-prefix"
    cp -a "${core_prefix}" "${staged}"
    cp "${core_prefix}/lib/libzlink.dylib" "${staged}/lib/libzlink.so.${version}"
    ln -s "libzlink.so.${version}" "${staged}/lib/libzlink.so.0"
    ln -s libzlink.so.0 "${staged}/lib/libzlink.so"
    core_prefix="${staged}"
  fi
  if ! command -v sha256sum >/dev/null 2>&1; then
    mkdir -p "${RUNNER_TEMP}/probe-bin"
    printf '#!/bin/sh\nexec shasum -a 256 "$@"\n' >"${RUNNER_TEMP}/probe-bin/sha256sum"
    chmod +x "${RUNNER_TEMP}/probe-bin/sha256sum"
    export PATH="${RUNNER_TEMP}/probe-bin:${PATH}"
  fi
  bash scripts/local-package/java/build-wsl.sh --core-prefix "${core_prefix}"
}

java_test() {
  local task
  local -a tasks
  # x64 Linux의 목록을 그대로 쓴다. 묶음 이름 "all"은 mapfile을 써서 bash 3.2에서 멈추므로 묶음마다 받는다.
  bash scripts/ci/framework-java-test.sh --tasks linux-x64 | awk '{ print $2 }' | LC_ALL=C sort -u >"${out}/tasks.txt"
  tasks=()
  while IFS= read -r task; do tasks+=("${task}"); done <"${out}/tasks.txt"
  # Java binding의 JAR에는 arm64와 macOS의 Core가 없다.
  ZLINK_LIBRARY_PATH="$(cat "${out}/core-library")"
  [[ -f "${ZLINK_LIBRARY_PATH}" ]] || { echo "Core library is missing: ${ZLINK_LIBRARY_PATH}" >&2; return 1; }
  export ZLINK_LIBRARY_PATH
  cd framework/languages/java
  # 옵션은 framework-java-test.sh와 같다.
  ./gradlew --no-daemon --max-workers=2 -Pzlink.includeSamples=false --continue "${tasks[@]}" 2>&1 \
    | tee "${out}/gradle.log" || echo "::warning::Some Gradle tasks failed; the summary names them"
}

case "${stage}:$#" in
  cpp-deps:1) cpp_deps ;;
  cpp-inputs:2) cpp_inputs "$2" ;;
  cpp-build:1) cpp_build ;;
  cpp-test:1) cpp_test ;;
  java-binding:2) java_binding "$2" ;;
  java-test:1) java_test ;;
  *) sed -n '4,9s/^# *//p' "$0" >&2; exit 2 ;;
esac
