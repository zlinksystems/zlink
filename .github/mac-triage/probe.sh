#!/usr/bin/env bash
# Checks the diagnosis tools and a few platform questions before the long build starts.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${TRIAGE_OUT:?}"
mkdir -p "${out}"
flags=(-std=c++20 -O2 -fexperimental-library)
patched=(-nostdinc++ -isystem "${LIBCXX_COPY:?}")

sudo DevToolsSecurity -enable || true
python3 "${here}/patch_libcxx.py" "$(xcrun --show-sdk-path)/usr/include/c++/v1" "${LIBCXX_COPY}"
clang++ "${flags[@]}" "${here}/probe.cpp" -o "${RUNNER_TEMP}/probe-sdk"
clang++ "${flags[@]}" "${patched[@]}" "${here}/probe.cpp" -o "${RUNNER_TEMP}/probe"

{
  echo "== std::function after a move"
  echo "SDK:             $("${RUNNER_TEMP}/probe-sdk" moved || true)"
  echo "copy, off:       $("${RUNNER_TEMP}/probe" moved || true)"
  echo "copy, on:        $(ZLINK_TRIAGE_FN_MOVE=1 "${RUNNER_TEMP}/probe" moved)"
  ZLINK_TRIAGE_FN_MOVE=1 "${RUNNER_TEMP}/probe" moved >/dev/null
  if "${RUNNER_TEMP}/probe" moved >/dev/null; then echo "the switch has no effect" >&2; exit 1; fi
  echo "== sockets"
  "${RUNNER_TEMP}/probe" sockets
  echo "== timers"
  "${RUNNER_TEMP}/probe" timers
} | tee "${out}/platform.txt"

"${RUNNER_TEMP}/probe" hang &
pid=$!
sleep 1
bash "${here}/stacks.sh" attach "${pid}" "${out}/stack-hang.txt"
sudo sample "${pid}" 1 -mayDie >"${out}/sample-hang.txt" 2>&1 || true
kill -9 "${pid}" || true
bash "${here}/stacks.sh" run 60 "${out}/stack-crash.txt" "${RUNNER_TEMP}/probe" crash || true
grep -m1 triage_hang_here "${out}/stack-hang.txt"
grep -m1 triage_crash_here "${out}/stack-crash.txt"

# Which CMake versions list the Visual Studio presets on this machine?
{
  echo "== cmake --list-presets=all"
  cd "${GITHUB_WORKSPACE}/framework/languages/cpp"
  export VCPKG_ROOT="${VCPKG_INSTALLATION_ROOT:-/usr/local/share/vcpkg}"
  python3 -m venv "${RUNNER_TEMP}/cmakes"
  for version in installed 3.28.3 3.31.6 4.0.3; do
    if [[ "${version}" == installed ]]; then
      tool=cmake
    else
      "${RUNNER_TEMP}/cmakes/bin/pip" install --quiet --disable-pip-version-check "cmake==${version}"
      tool="${RUNNER_TEMP}/cmakes/bin/cmake"
    fi
    echo "${version} ($("${tool}" --version | sed -n 1p)): windows-msvc lines=$("${tool}" --list-presets=all 2>&1 | grep -c windows-msvc || true)"
  done
  cmake --list-presets=all
} 2>&1 | tee "${out}/presets.txt"
