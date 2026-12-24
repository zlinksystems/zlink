#!/usr/bin/env bash
set -euo pipefail
# Build the Node connect token addon and the contract test issuer addon against a built Core UDP
# issuer. Both find the issuer next to them ($ORIGIN, @loader_path or the DLL search path), so the
# caller puts the issuer into the same folder.
# Usage: framework-node-connect-token-addon.sh <work-dir> <issuer-library> <out-dir>
work="${1:?work directory}"
issuer_library="${2:?issuer library to link (the import library on Windows)}"
out="${3:?output directory}"
repo="${PWD}"
mkdir -p "${work}" "${out}"
case "$(uname -s)" in
  MINGW* | MSYS*)
    # CMake and Node get drive-letter paths with forward slashes.
    work="$(cygpath -m "${work}")"
    issuer_library="$(cygpath -m "${issuer_library}")"
    repo="$(cygpath -m "${repo}")"
    # The MSVC environment comes from ./.github/actions/msvc-env; keep Ninja off other compilers on PATH.
    export CC=cl CXX=cl
    # The addons use the stable Node-API, so they need the Node headers and node.lib of the
    # running Node, taken from nodejs.org for exactly this version and checked against its
    # SHASUMS256.txt before use (the signature of SHASUMS256.txt itself is not verified).
    node_version="$(node -p process.version | tr -d '\r')"
    node_dev="${work}/node-dev"
    base="https://nodejs.org/dist/${node_version}"
    mkdir -p "${node_dev}/win-x64"
    curl -fsSL --retry 3 -o "${node_dev}/SHASUMS256.txt" "${base}/SHASUMS256.txt"
    curl -fsSL --retry 3 -o "${node_dev}/node-${node_version}-headers.tar.gz" \
      "${base}/node-${node_version}-headers.tar.gz"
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
    node_include="${node_dev}/node-${node_version}/include/node"
    platform_args=(-G Ninja "-DNODE_IMPORT_LIBRARY=${node_dev}/win-x64/node.lib")
    installed=bin
    ;;
  *)
    node_include="${NODE_INCLUDE_DIR:-$(dirname "$(dirname "$(command -v node)")")/include/node}"
    platform_args=()
    installed=lib
    ;;
esac
test -f "${node_include}/node_api.h"
cmake -S framework/languages/node/packages/framework/native/connect-token \
  -B "${work}/addon" -DCMAKE_BUILD_TYPE=Release -DZLINK_BUILD_CONNECT_TOKEN_TEST_ISSUER=ON \
  "-DNODE_INCLUDE_DIR=${node_include}" \
  "-DZLINK_UDP_ISSUER_INCLUDE_DIR=${repo}/core/udp/issuer/include" \
  "-DZLINK_UDP_ISSUER_LIBRARY=${issuer_library}" ${platform_args[@]+"${platform_args[@]}"}
cmake --build "${work}/addon" --parallel 2
cmake --install "${work}/addon" --prefix "${work}/stage"
cp "${work}/stage/${installed}/zlink_connect_token.node" \
  "${work}/stage/${installed}/zlink_connect_token_test_issuer.node" "${out}/"
