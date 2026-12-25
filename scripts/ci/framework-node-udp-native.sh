#!/usr/bin/env bash
set -euo pipefail
# Build the Core UDP issuer (shared) and the Node connect token addon plus the contract test
# issuer addon, and stage the three files the STREAM connect token tests load through
# ZLINK_UDP_NATIVE_DIR. Usage: framework-node-udp-native.sh <work-dir> <out-dir>
#   Linux:   OpenSSL issuer (libssl-dev), libzlink_udp_issuer.so, addons find it via $ORIGIN.
#   Windows: static OpenSSL issuer (vcpkg x64-windows-static-md, like .github/actions/udp-issuer),
#            zlink_udp_issuer.dll next to the addons.
#   macOS:   vendored libsodium issuer (like .github/actions/udp-issuer) named
#            libzlink_udp_issuer.so, the issuer file name the tests use on every
#            non-Windows platform; addons find it via @loader_path.
work="${1:?work directory}"
out="${2:?output directory}"
case "$(uname -s)" in
  MINGW* | MSYS*) platform=windows ;;
  Darwin) platform=macos ;;
  *) platform=linux ;;
esac
mkdir -p "${out}"

if [ "${platform}" = windows ]; then
  # CMake and Node get drive-letter paths with forward slashes.
  work="$(cygpath -m "${work}")"
  out="$(cygpath -m "${out}")"
  # The MSVC environment comes from ./.github/actions/msvc-env; keep Ninja off other compilers on PATH.
  export CC=cl CXX=cl
  "${VCPKG_INSTALLATION_ROOT}/vcpkg.exe" install openssl:x64-windows-static-md
  cmake -S core/udp -B "${work}/udp-issuer" -G Ninja -DBUILD_SHARED_LIBS=ON \
    -DCMAKE_BUILD_TYPE=Release -DZLINK_UDP_CRYPTO=openssl \
    "-DCMAKE_TOOLCHAIN_FILE=$(cygpath -m "${VCPKG_INSTALLATION_ROOT}")/scripts/buildsystems/vcpkg.cmake" \
    -DVCPKG_TARGET_TRIPLET=x64-windows-static-md \
    "-DCMAKE_INSTALL_PREFIX=${work}/udp-issuer-prefix"
  cmake --build "${work}/udp-issuer" --parallel 2 --target zlink_udp_issuer
  cmake --install "${work}/udp-issuer"

  issuer_file=zlink_udp_issuer.dll
  issuer_library="${work}/udp-issuer-prefix/lib/zlink_udp_issuer.lib"
  cp "${work}/udp-issuer-prefix/bin/${issuer_file}" "${out}/"
  # The shipped Windows issuer carries no OpenSSL DLL imports; keep the test copy the same.
  imports="$(dumpbin.exe -dependents "${out}/${issuer_file}")"
  echo "${imports}"
  if echo "${imports}" | grep -Eiq 'libcrypto|libssl'; then
    echo "${issuer_file} must not import OpenSSL DLLs" >&2
    exit 1
  fi
else
  issuer_file=libzlink_udp_issuer.so
  issuer_args=(-DZLINK_UDP_CRYPTO=openssl)
  if [ "${platform}" = macos ]; then
    # Runs after project(), so it replaces the .dylib suffix the Darwin platform file sets.
    printf 'set(CMAKE_SHARED_LIBRARY_SUFFIX ".so")\n' >"${work}.suffix.cmake"
    issuer_args=(-DZLINK_UDP_CRYPTO=sodium "-DCMAKE_PROJECT_INCLUDE=${work}.suffix.cmake")
  fi

  cmake -S core/udp -B "${work}/udp-issuer" -DBUILD_SHARED_LIBS=ON -DCMAKE_BUILD_TYPE=Release \
    "${issuer_args[@]}"
  cmake --build "${work}/udp-issuer" --parallel 2 --target zlink_udp_issuer

  issuer_library="${work}/udp-issuer/${issuer_file}"
  cp "${issuer_library}" "${out}/"
fi

bash scripts/ci/framework-node-connect-token-addon.sh "${work}" "${issuer_library}" "${out}"
if [ "${platform}" = macos ]; then
  # The issuer install name is @rpath/libzlink_udp_issuer.so and the addons carry @loader_path.
  otool -L "${out}/zlink_connect_token.node" "${out}/zlink_connect_token_test_issuer.node"
  otool -D "${out}/${issuer_file}"
fi

for file in zlink_connect_token.node zlink_connect_token_test_issuer.node "${issuer_file}"; do
  test -s "${out}/${file}"
done
# Both addons find the issuer next to them ($ORIGIN, @loader_path or the DLL search path),
# so load them from the staged folder.
node -e "for (const f of process.argv.slice(1)) { const a = require(f); if (typeof (a.open ?? a.issue) !== \"function\") throw new Error(f + \" has no entry point\"); } console.log(\"addons loaded\")" \
  "${out}/zlink_connect_token.node" "${out}/zlink_connect_token_test_issuer.node"
