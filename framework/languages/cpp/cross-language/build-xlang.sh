#!/usr/bin/env bash
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
languages="$(cd "$here/../.." && pwd)"
cd "${XLANG_SOURCE:?}"
export ZLINK_LOCAL_PACKAGE_ROOT="$PWD/.artifacts/wsl"
export RUNNER_TEMP="$XLANG_RUN_DIR/tmp"
export TMPDIR="$RUNNER_TEMP"
export DOTNET_CLI_HOME="$XLANG_RUN_DIR/dotnet"
export NUGET_PACKAGES="$XLANG_RUN_DIR/nuget"
export GRADLE_USER_HOME="$XLANG_RUN_DIR/gradle"
export npm_config_cache="$XLANG_RUN_DIR/npm-cache"
export BUILD_PARALLEL="${BUILD_PARALLEL:-2}"
mkdir -p "$RUNNER_TEMP" "$ZLINK_LOCAL_PACKAGE_ROOT/build"
unset ZLINK_LIBRARY_PATH
core_version="$(sed -n 's/^LIBZLINK_VERSION=//p' VERSION)"
core_prefix="$ZLINK_LOCAL_PACKAGE_ROOT/install/zlink-core/$core_version"
phase="${1:?common|dotnet|java|node|cpp}"

if [[ "$phase" == common ]]; then
  cc -Wall -Wextra -Werror -O2 -fPIC -shared "$here/observe-write.c" \
    -o "$XLANG_RUN_DIR/observe-write.so" -ldl
  bash scripts/wire/fetch-wire.sh
  upstream_prefix="${XLANG_CORE_PREFIX:-}"
  if [[ -z "$upstream_prefix" ]]; then
    cmake -S core -B "$XLANG_RUN_DIR/core" -G Ninja \
      -DCMAKE_BUILD_TYPE=Release -DENABLE_LTO=OFF -DZLINK_BUILD_TESTS=OFF \
      -DBUILD_TESTS=OFF -DBUILD_BENCHMARKS=OFF -DWITH_DOCS=OFF
    cmake --build "$XLANG_RUN_DIR/core" --parallel "$BUILD_PARALLEL" --target libzlink
    upstream_prefix="$(ZLINK_CORE_CACHE_DIR="$XLANG_RUN_DIR/core-cache" \
      bash scripts/gate/materialize-local-core-prefix.sh "$XLANG_RUN_DIR/core")"
  else
    bash scripts/local-package/core/verify-package.sh --prefix "$upstream_prefix"
  fi
  manifest="$upstream_prefix/share/zlink/core-package-provenance.json"
  revision="$(python3 - "$manifest" "$core_version" <<'PY'
import json, re, sys
from pathlib import Path
manifest = json.loads(Path(sys.argv[1]).read_text())
source = manifest["source"]
if (manifest["version"] != sys.argv[2] or source["dirty"] is not False or
        not re.fullmatch(r"[a-f0-9]{40}", source["revision"])):
    raise SystemExit("Core provenance mismatch")
print(source["revision"])
PY
)"
  if [[ "$revision" != "$XLANG_SHA" ]]; then
    native_tree="$(git rev-parse --verify "$revision:core")"
    target_tree="$(git rev-parse --verify "$XLANG_SHA:core")"
    if [[ "$native_tree" != "$target_tree" ]]; then
      echo "Core differs from target SHA. Unset XLANG_CORE_PREFIX to build from the selected commit." >&2
      exit 1
    fi
  fi
  echo "Core $core_version from $revision for $XLANG_SHA"
  mkdir -p "$(dirname "$core_prefix")"
  ln -s "$(realpath "$upstream_prefix")" "$core_prefix"
  exit 0
fi

# Compiler, SDK and package builds all consume the same verified Core prefix.
if [[ "$phase" == java ]]; then
  mkdir -p "$GRADLE_USER_HOME/init.d"
  cp scripts/ci/gradle/ci-mirror.gradle "$GRADLE_USER_HOME/init.d/"
fi
bash "scripts/local-package/$phase/build-wsl.sh" --core-prefix "$core_prefix"
case "$phase" in
  dotnet)
    python3 - "$ZLINK_LOCAL_PACKAGE_ROOT/nuget" "$XLANG_RUN_DIR/NuGet.kind6.config" <<'PYNU'
import sys
from pathlib import Path
from xml.etree import ElementTree as ET
config = Path("framework/languages/dotnet/nuget.config")
tree = ET.parse(config)
root = tree.getroot()
sources = root.find("packageSources")
ET.SubElement(sources, "add", key="xlang-local", value=sys.argv[1])
mapping = ET.SubElement(root, "packageSourceMapping")
for key, pattern in (("xlang-local", "Zlink"), ("nuget.org", "*")):
    source = ET.SubElement(mapping, "packageSource", key=key)
    ET.SubElement(source, "package", pattern=pattern)
tree.write(sys.argv[2], encoding="utf-8", xml_declaration=True)
PYNU
    host=framework/languages/dotnet/cross-language/Kind6
    mkdir -p "$host"
    cp "$languages/dotnet/cross-language/Kind6/"{Kind6.csproj,Program.cs} "$host/"
    options=framework/languages/dotnet/src/Systems.Zlink.Stream.Connector/Contracts/ZlinkStreamConnectorOptions.cs
    receive_limit=false
    if rg -q 'public int MaxReceivePayloadSize' "$options"; then receive_limit=true; fi
    dotnet build "$host/Kind6.csproj" -c Release -o "$XLANG_RUN_DIR/driver-dotnet" \
      -m:"$BUILD_PARALLEL" -p:Kind6ReceiveLimit="$receive_limit" \
      -p:RestoreConfigFile="$XLANG_RUN_DIR/NuGet.kind6.config"
    cmp "$core_prefix/lib/libzlink.so.$core_version" \
      "$XLANG_RUN_DIR/driver-dotnet/runtimes/linux-x64/native/libzlink.so.0"
    ;;
  java)
    cd framework/languages/java
    fixture=cross-language/Host/src/main/java/systems/zlink/crosslanguage/kind6
    mkdir -p "$fixture"
    cp "$languages/java/$fixture/Kind6.java" "$fixture/"
    ./gradlew --no-daemon -p cross-language \
      --init-script "$languages/java/cross-language/kind6.init.gradle" :Host:installDist
    ;;
  node)
    bash scripts/local-package/http-client/build-wsl.sh node
    ln -s wsl "$PWD/.artifacts/node-install"
    binding_version="$(sed -n 's/^ZLINK_BINDING_VERSION=//p' bindings/node/VERSION)"
    cd framework/languages/node
    bash ../../../scripts/ci/framework-node-pin-binding.sh "$binding_version"
    npm ci
    npm run build
    cp "$languages/node/cross-language/"kind6-* cross-language/
    node --check cross-language/kind6-server.cjs
    node --check cross-language/kind6-browser.mjs
    ./node_modules/.bin/esbuild cross-language/kind6-browser-page.ts --bundle --platform=browser \
      --format=esm --target=es2022 --outfile="$XLANG_RUN_DIR/kind6-browser-page.js"
    npm run "${XLANG_BROWSER_INSTALL_SCRIPT:-browser:install}"
    ;;
  cpp)
    : "${VCPKG_ROOT:?point to the prepared vcpkg checkout}"
    export VCPKG_MAX_CONCURRENCY="${VCPKG_MAX_CONCURRENCY:-$BUILD_PARALLEL}"
    export VCPKG_DOWNLOADS="${VCPKG_DOWNLOADS:-$XLANG_RUN_DIR/vcpkg-downloads}"
    export VCPKG_DEFAULT_BINARY_CACHE="${VCPKG_DEFAULT_BINARY_CACHE:-$XLANG_RUN_DIR/vcpkg-cache}"
    mkdir -p "$VCPKG_DOWNLOADS" "$VCPKG_DEFAULT_BINARY_CACHE"
    cmake -S core/udp -B "$XLANG_RUN_DIR/udp-issuer" -G Ninja \
      -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=ON -DZLINK_UDP_CRYPTO=openssl \
      -DCMAKE_INSTALL_PREFIX="$ZLINK_LOCAL_PACKAGE_ROOT/install/zlink-udp-issuer"
    cmake --build "$XLANG_RUN_DIR/udp-issuer" --parallel "$BUILD_PARALLEL" --target install
    cd framework/languages/cpp
    triplet="${ZLINK_VCPKG_TRIPLET:-x64-linux-zlink-release}"
    # zlink_kind6 does not use zlink_cpp_cross_language_host or etcd; configure
    # zlink_cpp_cross_language_host with --preset linux-ninja-cross-language-etcd
    # (-DVCPKG_MANIFEST_FEATURES=etcd -DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON).
    cmake --preset linux-ninja-release -B "$XLANG_RUN_DIR/cpp" \
      -DVCPKG_TARGET_TRIPLET="$triplet" -DVCPKG_HOST_TRIPLET="$triplet" \
      -DVCPKG_OVERLAY_TRIPLETS="$PWD/cmake/vcpkg-triplets" \
      -DCMAKE_CXX_COMPILER_LAUNCHER="${ZLINK_COMPILER_LAUNCHER:-}" \
      -DCMAKE_PROJECT_zlink_framework_cpp_INCLUDE="$here/kind6.cmake" \
      -DVCPKG_INSTALL_OPTIONS="--x-buildtrees-root=$XLANG_RUN_DIR/vcpkg-buildtrees;--x-packages-root=$XLANG_RUN_DIR/vcpkg-packages" \
      -DZLINK_FRAMEWORK_CPP_BUILD_CROSS_LANGUAGE=OFF \
      -DZLINK_FRAMEWORK_CPP_BUILD_TESTS=OFF -DZLINK_FRAMEWORK_CPP_BUILD_SAMPLES=OFF
    cmake --build "$XLANG_RUN_DIR/cpp" --parallel "$BUILD_PARALLEL" \
      --target zlink_kind6
    ;;
esac
