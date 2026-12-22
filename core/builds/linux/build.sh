#!/bin/bash

# Linux build script for libzlink
# Supports both x64 and arm64 architectures
# Requires: gcc, g++, make, cmake, pkg-config
#
set -e

# Get script directory and repo root early (before any cd commands)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
NORMALIZE_TIMESTAMPS_SH="$REPO_ROOT/core/tools/normalize_build_timestamps.sh"
export TMPDIR=/tmp
MAKE_BIN="$(command -v gmake || command -v make)"

# Read the sole release-version and ABI-soversion source.
[ -f "$REPO_ROOT/VERSION" ] || {
    echo "Repository VERSION file not found: $REPO_ROOT/VERSION" >&2
    exit 2
}
LIBZLINK_VERSION=$(sed -n 's/^LIBZLINK_VERSION=//p' "$REPO_ROOT/VERSION")
LIBZLINK_ABI_SOVERSION=$(sed -n 's/^LIBZLINK_ABI_SOVERSION=//p' "$REPO_ROOT/VERSION")
if ! [[ "$LIBZLINK_ABI_SOVERSION" =~ ^(0|[1-9][0-9]*)$ ]]; then
    echo "Invalid or missing LIBZLINK_ABI_SOVERSION in $REPO_ROOT/VERSION" >&2
    exit 2
fi

# Parse arguments: ARCH RUN_TESTS
ARCH="${1:-$(uname -m)}"
RUN_TESTS="${2:-OFF}"
BUILD_TYPE="Release"

# Normalize architecture name
# Convert from uname -m format to our naming convention
if [ "$ARCH" = "x86_64" ]; then
    ARCH="x64"
elif [ "$ARCH" = "aarch64" ]; then
    ARCH="arm64"
fi

# Validate architecture
if [ "$ARCH" != "x64" ] && [ "$ARCH" != "arm64" ]; then
    echo "Error: Invalid architecture '$ARCH'. Use 'x64' or 'arm64'"
    exit 1
fi

OUTPUT_DIR="core/dist/linux-${ARCH}"
QUIC_OPENSSL_PREFIX="$(cd "${QUIC_OPENSSL_PREFIX:?Set QUIC_OPENSSL_PREFIX to the pinned static OpenSSL prefix}" && pwd)"
BUILD_JOBS="${CMAKE_BUILD_PARALLEL_LEVEL:-$(nproc)}"

echo ""
echo "==================================="
echo "Linux Build Configuration"
echo "==================================="
echo "Architecture:      ${ARCH}"
echo "libzlink version:    ${LIBZLINK_VERSION}"
echo "ABI soversion:       ${LIBZLINK_ABI_SOVERSION}"
echo "RUN_TESTS:         ${RUN_TESTS}"
echo "Build type:        ${BUILD_TYPE}"
echo "Output directory:  ${OUTPUT_DIR}"
echo "==================================="
echo ""

# Change to repo root
cd "$REPO_ROOT"

# Create build directories
BUILD_DIR="core/build/linux-${ARCH}"
mkdir -p "$BUILD_DIR"
mkdir -p "$OUTPUT_DIR"

echo "Step 1: Using repository source for libzlink..."

# Step 2: Configure libzlink with CMake
echo ""
echo "Step 2: Configuring libzlink with CMake for ${ARCH}..."
cd "$BUILD_DIR"

LIBZLINK_SRC_ABS="$REPO_ROOT/core"

# Set architecture-specific CMake flags for cross-compilation if needed
CMAKE_ARCH_FLAGS=""
if [ "$ARCH" = "arm64" ]; then
    CMAKE_ARCH_FLAGS="-DCMAKE_SYSTEM_PROCESSOR=aarch64"
elif [ "$ARCH" = "x64" ]; then
    CMAKE_ARCH_FLAGS="-DCMAKE_SYSTEM_PROCESSOR=x86_64"
fi

# Determine BUILD_TESTS flag
BUILD_TESTS_FLAG="OFF"
if [ "$RUN_TESTS" = "ON" ]; then
    BUILD_TESTS_FLAG="ON"
fi

# The static archive (libzlink.a) is always built: unit tests in
# core/tests/unittest link against it, and the release archive ships it so
# vcpkg's default static triplet can consume the install prefix instead of
# building Core from source (issue #397).
BUILD_STATIC_FLAG="ON"

# Configure build
cmake "$LIBZLINK_SRC_ABS" \
    $CMAKE_ARCH_FLAGS \
    -DCMAKE_BUILD_TYPE="$BUILD_TYPE" \
    -DCMAKE_MAKE_PROGRAM="$MAKE_BIN" \
    -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
    -DCMAKE_EXPORT_COMPILE_COMMANDS=ON \
    -DBUILD_SHARED=ON \
    -DBUILD_STATIC="$BUILD_STATIC_FLAG" \
    -DBUILD_TESTS="$BUILD_TESTS_FLAG" \
    -DBUILD_BENCHMARKS=OFF \
    -DZLINK_WITH_QUIC_SERVER=ON \
    -DZLINK_QUIC_OPENSSL_ROOT="$QUIC_OPENSSL_PREFIX" \
    -DOPENSSL_ROOT_DIR="$QUIC_OPENSSL_PREFIX" \
    -DOPENSSL_INCLUDE_DIR="$QUIC_OPENSSL_PREFIX/include" \
    -DOPENSSL_SSL_LIBRARY="$QUIC_OPENSSL_PREFIX/lib/libssl.a" \
    -DOPENSSL_CRYPTO_LIBRARY="$QUIC_OPENSSL_PREFIX/lib/libcrypto.a" \
    -DOPENSSL_USE_STATIC_LIBS=TRUE \
    -DZLINK_CXX_STANDARD=17 \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DCMAKE_INSTALL_PREFIX="$(pwd)/install"

if [ -f "compile_commands.json" ]; then
    ln -sfn "$BUILD_DIR/compile_commands.json" "$REPO_ROOT/compile_commands.json"
    echo "Linked compile_commands.json -> $BUILD_DIR/compile_commands.json"
fi

# Step 3: Build libzlink
echo ""
echo "Step 3: Building libzlink for ${ARCH}..."
bash "$NORMALIZE_TIMESTAMPS_SH" "$PWD"
cmake --build . --parallel "$BUILD_JOBS"

# Step 4: Install
echo ""
echo "Step 4: Installing to output directory..."
cmake --install .

# Merge the full `make install` prefix (lib/cmake/zlink/*.cmake, libzlink.a,
# lib/pkgconfig/libzlink.pc, the complete include/ tree) into the output
# directory. This is additive: it sits alongside the flat libzlink.so /
# libzlink.so.<abi> / include/*.h files the steps below produce, which
# existing consumers (fetch-release.sh, node/java prebuild downloads,
# framework CI) still read from the archive root.
echo ""
echo "Step 4b: Merging install prefix into output directory..."
cp -a install/. "$REPO_ROOT/$OUTPUT_DIR/"

# Copy the exact versioned .so to output.
SO_FILE=$(find install/lib* -name "libzlink.so.${LIBZLINK_VERSION}" 2>/dev/null | head -n 1)
if [ -z "$SO_FILE" ]; then
    SO_FILE=$(find lib -name "libzlink.so.${LIBZLINK_VERSION}" 2>/dev/null | head -n 1)
fi

if [ -n "$SO_FILE" ]; then
    TARGET_SO="$REPO_ROOT/$OUTPUT_DIR/libzlink.so"
    find "$REPO_ROOT/$OUTPUT_DIR" -maxdepth 1 \( -type f -o -type l \) -name 'libzlink.so*' -delete
    cp "$SO_FILE" "$TARGET_SO"
    echo "Copied: $SO_FILE -> $TARGET_SO"
    ln -sfn "libzlink.so" "$REPO_ROOT/$OUTPUT_DIR/libzlink.so.${LIBZLINK_ABI_SOVERSION}"
    echo "Linked: $REPO_ROOT/$OUTPUT_DIR/libzlink.so.${LIBZLINK_ABI_SOVERSION} -> libzlink.so"
else
    echo "Error: libzlink.so not found!"
    exit 1
fi

# Copy public headers
echo ""
echo "Copying public headers..."
INCLUDE_DIR="$REPO_ROOT/$OUTPUT_DIR/include"
mkdir -p "$INCLUDE_DIR"
cp install/include/zlink.h "$INCLUDE_DIR/"
cp install/include/zlink_enum.h "$INCLUDE_DIR/"
cp install/include/zlink_errno.h "$INCLUDE_DIR/"
echo "Copied public headers -> $INCLUDE_DIR/"

cd "$REPO_ROOT"

# Step 4c: the QUIC client that connectors load for udp:// endpoints.
echo ""
echo "Step 4c: Building and installing the QUIC client..."
CLIENT_BUILD_DIR="core/build/linux-${ARCH}-quic-client"
cmake -S core/quic-client -B "$CLIENT_BUILD_DIR" -DCMAKE_BUILD_TYPE="$BUILD_TYPE" $CMAKE_ARCH_FLAGS \
    -DZLINK_CLIENT_OPENSSL_ROOT="$QUIC_OPENSSL_PREFIX"
cmake --build "$CLIENT_BUILD_DIR" --parallel "$BUILD_JOBS"
cmake --install "$CLIENT_BUILD_DIR" --prefix "$REPO_ROOT/$OUTPUT_DIR"

# Step 5: Run tests (if enabled)
if [ "$RUN_TESTS" = "ON" ]; then
    echo ""
    echo "Step 5: Running tests..."
    TEST_DIR="$BUILD_DIR"
    bash "$REPO_ROOT/core/tests/run_test_lanes.sh" \
        --build-dir "$TEST_DIR" \
        --include-e2e
    ctest --test-dir "$CLIENT_BUILD_DIR" --no-tests=error --output-on-failure
fi

# Step 6: Verify build
echo ""
echo "Step 6: Verifying build for ${ARCH}..."
FINAL_SO="$OUTPUT_DIR/libzlink.so"

if [ -f "$FINAL_SO" ]; then
    bash "$SCRIPT_DIR/../common/verify-linux-quic.sh" "$FINAL_SO" "$OUTPUT_DIR/lib/libzlink.a"
    FINAL_CLIENT_SO="$OUTPUT_DIR/lib/libzlink_quic_client.so"
    bash "$SCRIPT_DIR/../common/verify-linux-quic.sh" --client "$FINAL_CLIENT_SO"
    bash core/quic-client/check-symbols.sh nm "$CLIENT_BUILD_DIR/libzlink_quic_client.a" \
        "$FINAL_CLIENT_SO" "$QUIC_OPENSSL_PREFIX/lib/libssl.a"
    echo "File size: $(stat -c%s "$FINAL_SO") bytes"

    # Verify architecture using readelf (if available)
    if command -v readelf &> /dev/null; then
        echo "Architecture verification:"
        MACHINE=$(readelf -h "$FINAL_SO" | grep Machine | awk '{print $2}')
        echo "ELF Machine: $MACHINE"
    fi

    echo ""
    echo "==================================="
    echo "Build completed successfully!"
    echo "Output: $FINAL_SO"
    echo "==================================="
else
    echo "Error: Build failed - $FINAL_SO not found"
    exit 1
fi
