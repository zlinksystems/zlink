#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail
export LC_ALL=C

if [[ $# -lt 1 || $# -gt 2 || ( $# == 2 && $2 != --simulator-tests ) ]]; then
  echo "usage: LLVM_BIN=<llvm-bin-dir> $0 <output-dir> [--simulator-tests]" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$1"
out=$(cd "$1" && pwd)
simulator_tests=false
if [[ $# == 2 ]]; then simulator_tests=true; fi
: "${LLVM_BIN:?Set LLVM_BIN to the directory containing the LLVM tools}"
for tool in llvm-nm llvm-objcopy llvm-objdump; do
  [[ -x "$LLVM_BIN/$tool" ]] || { echo "missing $LLVM_BIN/$tool" >&2; exit 1; }
done
framework="$out/ZlinkQuicClient.xcframework"
if [[ -e "$framework" ]]; then
  echo "$framework already exists; choose a new output directory" >&2
  exit 1
fi
jobs=$(sysctl -n hw.logicalcpu)
# Match the Unity UDP client's iOS minimum version (core/udp/unity/native/build_ios.sh:11).
ios_minimum=13.0
# Clang's first supported arm64 simulator target is iOS 14.0.
arm_simulator_minimum=14.0
host_arch=$(uname -m)
host_simulator_minimum=$ios_minimum
if [[ "$host_arch" == arm64 ]]; then host_simulator_minimum=$arm_simulator_minimum; fi
scratch=$(mktemp -d "$out/openssl-source.XXXXXX")
trap 'rm -rf -- "$scratch"' EXIT

stage() (
  label=$1
  shift
  SECONDS=0
  trap 'rc=$?; echo "[$label] elapsed=${SECONDS}s exit=$rc"' EXIT
  echo "[$label] start"
  "$@"
)

read_openssl_inputs() {
  local inputs key value
  inputs=$(env -u QUIC_OPENSSL_VERSION -u QUIC_OPENSSL_SHA256 \
    bash "$here/build-openssl-linux.sh" --print-inputs)
  while IFS='=' read -r key value; do
    case $key in
      QUIC_OPENSSL_VERSION) version=$value ;;
      QUIC_OPENSSL_SHA256) sha=$value ;;
      QUIC_OPENSSL_URL) url=$value ;;
    esac
  done <<< "$inputs"
  if [[ -z ${version:-} || -z ${sha:-} || -z ${url:-} ]]; then
    echo "OpenSSL builder did not provide version, SHA-256 and URL" >&2
    return 1
  fi
}

download_openssl() {
  local archive="openssl-$version.tar.gz"
  if [[ -n ${QUIC_OPENSSL_ARCHIVE:-} ]]; then
    cp "$QUIC_OPENSSL_ARCHIVE" "$scratch/$archive"
  else
    curl --fail --silent --show-error --location \
      "${url}openssl-$version/$archive" -o "$scratch/$archive"
  fi
  # macOS provides shasum; build-openssl-linux.sh uses Linux-only sha256sum.
  (cd "$scratch" && printf '%s  %s\n' "$sha" "$archive" | shasum -a 256 --check)
}

build_openssl() (
  local source_dir=$1 prefix=$2 target=$3 deployment=$4 openssldir=$5
  mkdir -p "$source_dir"
  tar -xzf "$scratch/openssl-$version.tar.gz" -C "$source_dir" --strip-components=1
  cd "$source_dir"
  local asm=()
  # OpenSSL's x86_64 assembly declares OPENSSL_ia32cap_P as a common symbol.
  # Apple's ld -r keeps common symbols external and has no option to define
  # them, so the exported symbols list cannot hide it. The x86_64 slice only
  # runs in the Intel simulator, so it uses the C implementation instead.
  if [[ "$target" == iossimulator-x86_64-xcrun ]]; then asm=(no-asm); fi
  ./Configure "$target" no-shared no-dso no-module no-tests ${asm[@]+"${asm[@]}"} "$deployment" \
    --prefix="$prefix" --openssldir="$openssldir" --libdir=lib
  make -j "$jobs" install_dev
)

build_client() {
  local sdk=$1 arch=$2 slice=$3 minimum=$4
  local targets=(zlink_quic_client) emulator=()
  if [[ "$sdk" == iphonesimulator && "$arch" == "$host_arch" ]] && "$simulator_tests"; then
    targets+=(zlink_quic_client_test zlink_quic_platform_test zlink_quic_client_dns_test)
    emulator+=('-DCMAKE_CROSSCOMPILING_EMULATOR=xcrun;simctl;spawn;booted')
  fi
  cmake -S "$here" -B "$slice/cmake" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_SYSTEM_NAME=iOS -DCMAKE_OSX_SYSROOT="$sdk" -DCMAKE_OSX_ARCHITECTURES="$arch" \
    -DCMAKE_OSX_DEPLOYMENT_TARGET="$minimum" \
    -DZLINK_IOS_OPENSSL_VERSION="$version" -DZLINK_CLIENT_OPENSSL_ROOT="$slice/openssl" \
    ${emulator[@]+"${emulator[@]}"}
  cmake --build "$slice/cmake" --parallel "$jobs" --target "${targets[@]}"
}

package_slice() {
  local sdk=$1 arch=$2 platform=$3 slice=$4 minimum=$5
  local inputs=() renamed=() path
  while IFS= read -r path; do inputs+=("$path"); done < "$slice/cmake/zlink_quic_client.inputs"
  bash "$here/isolate-ios-symbols.sh" "$LLVM_BIN" "$slice/isolated" "${inputs[@]}"
  for path in "${inputs[@]}"; do renamed+=("$slice/isolated/$(basename "$path")"); done
  sed 's/^/_/' "$slice/cmake/zlink_quic_client.symbols" > "$slice/exports.txt"

  # Resolve the client's dependency closure and localize every definition
  # outside the C ABI in the resulting relocatable object.
  xcrun --sdk "$sdk" ld -r -arch "$arch" -platform_version "$platform" "$minimum" \
    "$(xcrun --sdk "$sdk" --show-sdk-version)" -syslibroot "$(xcrun --sdk "$sdk" --show-sdk-path)" \
    -exported_symbols_list "$slice/exports.txt" -force_load "${renamed[0]}" \
    "${renamed[@]:1}" -o "$slice/zlink_quic_client.o"
  xcrun --sdk "$sdk" libtool -static -o "$slice/libzlink_quic_client.a" "$slice/zlink_quic_client.o"
  xcrun lipo -info "$slice/libzlink_quic_client.a"
  xcrun lipo "$slice/libzlink_quic_client.a" -verify_arch "$arch"
  local build_info expected_platform=ios
  if [[ "$sdk" == iphonesimulator ]]; then expected_platform=iossimulator; fi
  build_info=$("$LLVM_BIN/llvm-objdump" --macho --private-headers "$slice/zlink_quic_client.o" |
    sed -n '/LC_BUILD_VERSION/,+5p')
  printf '%s\n' "$build_info"
  if ! awk -v expected="$expected_platform" -v minimum="$minimum" '
    $1 == "platform" && $2 == expected { platform_ok = 1 }
    $1 == "minos" && ($2 == minimum || $2 == minimum ".0") { minimum_ok = 1 }
    END { exit !(platform_ok && minimum_ok) }
  ' <<< "$build_info"; then
    echo "unexpected Mach-O platform or minimum iOS version for $sdk/$arch" >&2
    return 1
  fi
  "$LLVM_BIN/llvm-nm" -uj "$slice/libzlink_quic_client.a" > "$out/logs/$sdk-$arch-undefined.txt"
  bash "$here/check-symbols.sh" --macho "$LLVM_BIN/llvm-nm" "$slice/libzlink_quic_client.a" \
    "$slice/cmake/zlink_quic_client.symbols" "$slice/isolated/rename.txt"
}

build_slice() {
  local sdk=$1 arch=$2 target=$3 platform=$4 deployment_flag=$5 minimum=$6
  local slice="$out/$sdk-$arch"
  stage "$sdk/$arch OpenSSL" build_openssl "$scratch/$sdk-$arch" "$slice/openssl" \
    "$target" "$deployment_flag=$minimum" /zlink-quic-private
  stage "$sdk/$arch CMake" build_client "$sdk" "$arch" "$slice" "$minimum"
  stage "$sdk/$arch Mach-O isolation" package_slice "$sdk" "$arch" "$platform" "$slice" "$minimum"
}

package_framework() {
  mkdir -p "$out/headers" "$out/simulator"
  cp "$here/zlink_quic_client.h" "$out/headers/"
  printf 'module ZlinkQuicClient { header "zlink_quic_client.h" export * }\n' \
    > "$out/headers/module.modulemap"
  xcrun lipo -create "$out/iphonesimulator-arm64/libzlink_quic_client.a" \
    "$out/iphonesimulator-x86_64/libzlink_quic_client.a" -output "$out/simulator/libzlink_quic_client.a"
  xcodebuild -create-xcframework \
    -library "$out/iphoneos-arm64/libzlink_quic_client.a" -headers "$out/headers" \
    -library "$out/simulator/libzlink_quic_client.a" -headers "$out/headers" \
    -output "$framework"
  plutil -p "$framework/Info.plist"
}

build_coexistence_test() {
  local slice="$out/iphonesimulator-$host_arch" peer="$out/peer-openssl"
  local sdk=iphonesimulator target="$host_arch-apple-ios$host_simulator_minimum-simulator"
  local headers="$framework/ios-arm64_x86_64-simulator/Headers"
  local packaged="$framework/ios-arm64_x86_64-simulator/libzlink_quic_client.a"
  local sysroot raw=() path
  sysroot=$(xcrun --sdk "$sdk" --show-sdk-path)
  while IFS= read -r path; do raw+=("$path"); done < "$slice/cmake/zlink_quic_client.inputs"
  # The .inputs order is defined by CMakeLists.txt:94-102.
  local ngtcp2_archive=${raw[2]} libssl_archive=${raw[3]}
  local cc=(xcrun --sdk "$sdk" clang -target "$target" -isysroot "$sysroot")
  local peer_libs=("$peer/lib/libssl.a" "$peer/lib/libcrypto.a")
  "${cc[@]}" -std=c11 -Wall -Wextra -Werror -I "$headers" -I "$peer/include" \
    -fmodules -fmodule-map-file="$headers/module.modulemap" -fmodules-cache-path="$out/module-cache" \
    -I "$here/../third_party/ngtcp2/lib/includes" -I "$slice/cmake/ngtcp2/lib/includes" \
    -c "$here/test_zlink_quic_ios_coexist.c" -o "$out/coexist.o"

  "${cc[@]}" "$out/coexist.o" "$packaged" "$ngtcp2_archive" \
    -Xlinker -force_load -Xlinker "${peer_libs[0]}" "${peer_libs[1]}" \
    -Xlinker -map -Xlinker "$out/logs/coexist-link.map" -o "$out/quic-ios-coexist"
  xcrun vtool -show-build "$out/quic-ios-coexist"
  xcrun otool -L "$out/quic-ios-coexist"

  # Use the same product inputs before isolation. Force both raw libssl
  # archives into the link so lazy archive search cannot mask a collision.
  if "${cc[@]}" "$out/coexist.o" "${raw[0]}" "${raw[1]}" "$ngtcp2_archive" \
       -Xlinker -force_load -Xlinker "$libssl_archive" \
       -Xlinker -force_load -Xlinker "${peer_libs[0]}" "${peer_libs[1]}" \
       -o "$out/quic-ios-unisolated" > "$out/logs/coexist-unisolated.log" 2>&1; then
    echo "unisolated link control unexpectedly succeeded" >&2
    return 1
  fi
  if ! grep -E "duplicate symbol.*(_SSL_CTX_new|_TLS_client_method)" "$out/logs/coexist-unisolated.log"; then
    cat "$out/logs/coexist-unisolated.log" >&2
    echo "unisolated link failed without the expected OpenSSL duplicate" >&2
    return 1
  fi
  echo "RED: unisolated OpenSSL definitions collided as expected"
}

xcodebuild -version
cmake --version
"$LLVM_BIN/llvm-objcopy" --version
for sdk in iphoneos iphonesimulator; do
  echo "$sdk SDK $(xcrun --sdk "$sdk" --show-sdk-version)"
done
mkdir -p "$out/logs"
read_openssl_inputs
stage "OpenSSL $version download and SHA-256" download_openssl
build_slice iphoneos arm64 ios64-xcrun ios -miphoneos-version-min "$ios_minimum"
build_slice iphonesimulator x86_64 iossimulator-x86_64-xcrun ios-simulator -mios-simulator-version-min "$ios_minimum"
build_slice iphonesimulator arm64 iossimulator-arm64-xcrun ios-simulator -mios-simulator-version-min "$arm_simulator_minimum"
stage XCFramework package_framework
if "$simulator_tests"; then
  stage "independent simulator OpenSSL" build_openssl "$scratch/peer" "$out/peer-openssl" \
    "iossimulator-$host_arch-xcrun" "-mios-simulator-version-min=$host_simulator_minimum" /zlink-quic-coexist
  stage "simulator coexistence links" build_coexistence_test
fi
