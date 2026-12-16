#!/usr/bin/env bash
set -euo pipefail
# Build the standalone UDP issuer (shared) and the Node connect token addon plus the contract test
# issuer addon, and stage the three files the STREAM connect token tests load through
# ZLINK_UDP_NATIVE_DIR. Usage: framework-node-udp-native.sh <work-dir> <out-dir>
#   Linux:   OpenSSL issuer (libssl-dev), libzlink_udp_issuer.so, addons find it via $ORIGIN.
#   Windows: static OpenSSL issuer (vcpkg x64-windows-static-md, like framework-release.yml),
#            zlink_udp_issuer.dll next to the addons; Node headers and node.lib from nodejs.org.
#   macOS:   static OpenSSL issuer (like .github/actions/udp-issuer) named
#            libzlink_udp_issuer.so, the issuer file name the opener and the tests use on every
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
  repo="$(cygpath -m "${PWD}")"
  # The MSVC environment comes from ./.github/actions/msvc-env; keep Ninja off other compilers on PATH.
  export CC=cl CXX=cl
  "${VCPKG_INSTALLATION_ROOT}/vcpkg.exe" install openssl:x64-windows-static-md
  cmake -S core/connect-token -B "${work}/udp-issuer" -G Ninja -DBUILD_SHARED_LIBS=ON \
    -DCMAKE_BUILD_TYPE=Release -DZLINK_CONNECT_TOKEN_BUILD_TESTS=OFF \
    "-DCMAKE_TOOLCHAIN_FILE=$(cygpath -m "${VCPKG_INSTALLATION_ROOT}")/scripts/buildsystems/vcpkg.cmake" \
    -DVCPKG_TARGET_TRIPLET=x64-windows-static-md \
    "-DCMAKE_INSTALL_PREFIX=${work}/udp-issuer-prefix"
  cmake --build "${work}/udp-issuer" --parallel 2 --target zlink_udp_issuer
  cmake --install "${work}/udp-issuer"

  # The addons use the stable Node-API, so they need the Node headers and node.lib of the
  # running Node, taken from nodejs.org for exactly this version and checked against its
  # SHASUMS256.txt before use (the signature of SHASUMS256.txt itself is not verified).
  node_version="$(node -p process.version | tr -d '\r')"
  node_dev="${work}/node-dev"
  mkdir -p "${node_dev}"
  base="https://nodejs.org/dist/${node_version}"
  curl -fsSL --retry 3 -o "${node_dev}/SHASUMS256.txt" "${base}/SHASUMS256.txt"
  curl -fsSL --retry 3 -o "${node_dev}/node-${node_version}-headers.tar.gz" \
    "${base}/node-${node_version}-headers.tar.gz"
  mkdir -p "${node_dev}/win-x64"
  curl -fsSL --retry 3 -o "${node_dev}/win-x64/node.lib" "${base}/win-x64/node.lib"
  (
    cd "${node_dev}"
    for entry in "node-${node_version}-headers.tar.gz" win-x64/node.lib; do
      line="$(grep -E "^[0-9a-f]{64}  ${entry//./\\.}\$" SHASUMS256.txt)" \
        || { echo "${entry} is not listed in SHASUMS256.txt for ${node_version}" >&2; exit 1; }
      echo "${line}" | sha256sum -c -
    done
    tar -xzf "node-${node_version}-headers.tar.gz"
  )
  cmake -S framework/languages/node/packages/framework/native/connect-token \
    -B "${work}/addon" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DZLINK_BUILD_CONNECT_TOKEN_TEST_ISSUER=ON \
    "-DNODE_INCLUDE_DIR=${node_dev}/node-${node_version}/include/node" \
    "-DNODE_IMPORT_LIBRARY=${node_dev}/win-x64/node.lib" \
    "-DZLINK_UDP_ISSUER_INCLUDE_DIR=${repo}/core/connect-token/include" \
    "-DZLINK_UDP_ISSUER_LIBRARY=${work}/udp-issuer-prefix/lib/zlink_udp_issuer.lib"
  cmake --build "${work}/addon" --parallel 2
  cmake --install "${work}/addon" --prefix "${work}/stage"
  issuer_file=zlink_udp_issuer.dll
  cp "${work}/stage/bin/zlink_connect_token.node" \
    "${work}/stage/bin/zlink_connect_token_test_issuer.node" \
    "${work}/udp-issuer-prefix/bin/${issuer_file}" "${out}/"
  # The shipped Windows issuer carries no OpenSSL DLL imports; keep the test copy the same.
  imports="$(dumpbin.exe -dependents "${out}/${issuer_file}")"
  echo "${imports}"
  if echo "${imports}" | grep -Eiq 'libcrypto|libssl'; then
    echo "${issuer_file} must not import OpenSSL DLLs" >&2
    exit 1
  fi
else
  node_include="${NODE_INCLUDE_DIR:-$(dirname "$(dirname "$(command -v node)")")/include/node}"
  test -f "${node_include}/node_api.h"
  issuer_file=libzlink_udp_issuer.so
  issuer_args=()
  if [ "${platform}" = macos ]; then
    brew list --versions openssl@3 >/dev/null || brew install openssl@3
    # Runs after project(), so it replaces the .dylib suffix the Darwin platform file sets.
    printf 'set(CMAKE_SHARED_LIBRARY_SUFFIX ".so")\n' >"${work}.suffix.cmake"
    issuer_args=("-DOPENSSL_ROOT_DIR=$(brew --prefix openssl@3)"
      "-DCMAKE_PROJECT_INCLUDE=${work}.suffix.cmake")
  fi

  cmake -S core/connect-token -B "${work}/udp-issuer" -DBUILD_SHARED_LIBS=ON -DCMAKE_BUILD_TYPE=Release \
    "${issuer_args[@]}"
  cmake --build "${work}/udp-issuer" --parallel 2 --target zlink_udp_issuer

  cmake -S framework/languages/node/packages/framework/native/connect-token \
    -B "${work}/addon" -DCMAKE_BUILD_TYPE=Release -DZLINK_BUILD_CONNECT_TOKEN_TEST_ISSUER=ON \
    "-DNODE_INCLUDE_DIR=${node_include}" \
    "-DZLINK_UDP_ISSUER_INCLUDE_DIR=${PWD}/core/connect-token/include" \
    "-DZLINK_UDP_ISSUER_LIBRARY=${work}/udp-issuer/${issuer_file}"
  cmake --build "${work}/addon" --parallel 2
  cmake --install "${work}/addon" --prefix "${work}/stage"

  cp "${work}/stage/lib/zlink_connect_token.node" \
    "${work}/stage/lib/zlink_connect_token_test_issuer.node" \
    "${work}/udp-issuer/${issuer_file}" "${out}/"
  if [ "${platform}" = macos ]; then
    # The issuer install name is @rpath/libzlink_udp_issuer.so and the addons carry @loader_path.
    otool -L "${out}/zlink_connect_token.node" "${out}/zlink_connect_token_test_issuer.node"
    references="$(otool -L "${out}/${issuer_file}")"
    echo "${references}"
    if echo "${references}" | grep -Eiq 'libcrypto|libssl|openssl'; then
      echo "${issuer_file} must not reference OpenSSL" >&2
      exit 1
    fi
  fi
fi

for file in zlink_connect_token.node zlink_connect_token_test_issuer.node "${issuer_file}"; do
  test -s "${out}/${file}"
done
# Both addons find the issuer next to them ($ORIGIN, @loader_path or the DLL search path),
# so load them from the staged folder.
node -e "for (const f of process.argv.slice(1)) { const a = require(f); if (typeof (a.open ?? a.issue) !== \"function\") throw new Error(f + \" has no entry point\"); } console.log(\"addons loaded\")" \
  "${out}/zlink_connect_token.node" "${out}/zlink_connect_token_test_issuer.node"
