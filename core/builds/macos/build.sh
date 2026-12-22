#!/bin/bash

# macOS build script for libzlink
# Supports both x86_64 and arm64 architectures. A build for the other
# architecture than the host's is a cross build: it compiles, links and
# checks the artifact, but cannot run it (no tests, no consumer program).
# Requires: Xcode Command Line Tools, cmake
#
set -euo pipefail

# Get script directory and repo root early (before any cd commands)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"

# Read the only release-version source.
[ -f "$REPO_ROOT/VERSION" ] || {
    echo "Repository VERSION file not found: $REPO_ROOT/VERSION" >&2
    exit 2
}
LIBZLINK_VERSION=$(grep '^LIBZLINK_VERSION=' "$REPO_ROOT/VERSION" | cut -d'=' -f2)

macos_rpaths() {
    awk '
        $1 == "cmd" && $2 == "LC_RPATH" {
            if (getline <= 0 || $1 != "cmdsize") exit 2
            if (getline <= 0 || $1 != "path") exit 2
            rpath = $0
            sub(/^[[:space:]]*path[[:space:]]+/, "", rpath)
            sub(/[[:space:]]+\(offset [0-9]+\)$/, "", rpath)
            print rpath
        }
    '
}

verify_built_macos_rpath() {
    local binary="$1"
    local rpaths rpath
    local count=0

    if ! rpaths="$(otool -l "$binary" | macos_rpaths)"; then
        echo "Error: failed to inspect LC_RPATH in $binary" >&2
        exit 1
    fi
    while IFS= read -r rpath; do
        [ -n "$rpath" ] || continue
        count=$((count + 1))
        if [ "$rpath" != "@loader_path" ]; then
            echo "Error: unexpected LC_RPATH in $binary: $rpath" >&2
            exit 1
        fi
    done <<< "$rpaths"
    if [ "$count" -ne 1 ]; then
        echo "Error: expected exactly one @loader_path LC_RPATH in $binary, found $count" >&2
        exit 1
    fi
}

# True when the Mach-O file contains a slice for ${ARCH} (set below).
has_arch() {
    case " $(lipo -archs "$1") " in
        *" $ARCH "*) return 0 ;;
        *) return 1 ;;
    esac
}

# Parse arguments: ARCH RUN_TESTS
ARCH="${1:-$(uname -m)}"
RUN_TESTS="${2:-OFF}"
BUILD_TYPE="Release"
OUTPUT_DIR="core/dist/macos-${ARCH}"
QUIC_OPENSSL_PREFIX="$(cd "${QUIC_OPENSSL_PREFIX:?Set QUIC_OPENSSL_PREFIX to the pinned static OpenSSL prefix}" && pwd)"

# Normalize architecture name
if [ "$ARCH" = "x64" ]; then
    ARCH="x86_64"
fi

# Validate architecture
if [ "$ARCH" != "x86_64" ] && [ "$ARCH" != "arm64" ]; then
    echo "Error: Invalid architecture '$ARCH'. Use 'x86_64' or 'arm64'"
    exit 1
fi

# An Intel macOS host cannot execute an arm64 binary (the hosted arm64 macOS
# runners have not picked up jobs since 2026-12-10), so arm64 is cross built
# there: tests and the clean-consumer run of verify-package.sh are skipped.
HOST_ARCH="$(uname -m)"
CROSS_BUILD=0
if [ "$ARCH" != "$HOST_ARCH" ]; then
    CROSS_BUILD=1
    if [ "$RUN_TESTS" = "ON" ]; then
        echo "Error: cannot run tests for ${ARCH} on a ${HOST_ARCH} host; pass RUN_TESTS=OFF" >&2
        exit 1
    fi
fi

echo ""
echo "==================================="
echo "macOS Build Configuration"
echo "==================================="
echo "Architecture:      ${ARCH}$([ "$CROSS_BUILD" = 1 ] && echo " (cross build on ${HOST_ARCH})")"
echo "libzlink version:    ${LIBZLINK_VERSION}"
echo "RUN_TESTS:         ${RUN_TESTS}"
echo "Build type:        ${BUILD_TYPE}"
echo "Output directory:  ${OUTPUT_DIR}"
echo "==================================="
echo ""

# Change to repo root
cd "$REPO_ROOT"

# Create build directories
BUILD_DIR="core/build/macos-${ARCH}"
mkdir -p "$BUILD_DIR"
mkdir -p "$OUTPUT_DIR"

echo "Step 1: Using local repository source for libzlink..."

# Step 2: Configure libzlink with CMake for ${ARCH}
echo ""
echo "Step 2: Configuring libzlink with CMake for ${ARCH}..."
cd "$BUILD_DIR"

LIBZLINK_SRC_ABS="$REPO_ROOT/core"

# Set architecture-specific CMake flags
CMAKE_ARCH_FLAGS=("-DCMAKE_OSX_ARCHITECTURES=$ARCH")

# Determine BUILD_TESTS flag
BUILD_TESTS_FLAG="OFF"
if [ "$RUN_TESTS" = "ON" ]; then
    BUILD_TESTS_FLAG="ON"
fi
# The static archive (libzlink.a) is always built: internal contract tests
# use private Core helpers not exported from the distributable dylib, and
# the release archive ships it so vcpkg's default static triplet can
# consume the install prefix instead of building Core from source
# (issue #397).
BUILD_STATIC_FLAG="ON"

# Configure build
OPENSSL_ROOT_DIR="${OPENSSL_ROOT_DIR:-}"
if [ -z "$OPENSSL_ROOT_DIR" ]; then
    if command -v brew >/dev/null 2>&1; then
        OPENSSL_ROOT_DIR=$(brew --prefix openssl@3 2>/dev/null || brew --prefix openssl 2>/dev/null)
    fi
fi

# The OpenSSL libraries are linked into and bundled with the output, so they
# must be built for ${ARCH}. A cross build gets them from OPENSSL_ROOT_DIR
# (the Homebrew prefix of the host's package manager is the host's arch).
if [ -n "$OPENSSL_ROOT_DIR" ]; then
    for openssl_lib in "$OPENSSL_ROOT_DIR/lib/libssl.3.dylib" "$OPENSSL_ROOT_DIR/lib/libcrypto.3.dylib"; do
        if [ -f "$openssl_lib" ] && ! has_arch "$openssl_lib"; then
            echo "Error: $openssl_lib is $(lipo -archs "$openssl_lib"), not ${ARCH}; set OPENSSL_ROOT_DIR to an ${ARCH} OpenSSL 3 prefix" >&2
            exit 1
        fi
    done
fi

CMAKE_OPENSSL_ARGS=()
if [ -n "$OPENSSL_ROOT_DIR" ]; then
    echo "Using OpenSSL from: $OPENSSL_ROOT_DIR"
    CMAKE_OPENSSL_ARGS=(
        "-DOPENSSL_ROOT_DIR=$OPENSSL_ROOT_DIR"
        "-DOPENSSL_LIBRARIES=$OPENSSL_ROOT_DIR/lib/libssl.dylib;$OPENSSL_ROOT_DIR/lib/libcrypto.dylib"
        "-DOPENSSL_INCLUDE_DIR=$OPENSSL_ROOT_DIR/include"
    )
fi

cmake "$LIBZLINK_SRC_ABS" \
    "${CMAKE_ARCH_FLAGS[@]}" \
    "${CMAKE_OPENSSL_ARGS[@]}" \
    -DCMAKE_BUILD_TYPE="$BUILD_TYPE" \
    -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
    -DBUILD_SHARED=ON \
    -DBUILD_STATIC="$BUILD_STATIC_FLAG" \
    -DBUILD_TESTS="$BUILD_TESTS_FLAG" \
    -DZLINK_CXX_STANDARD=17 \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DCMAKE_INSTALL_PREFIX="$(pwd)/install" \
    -DCMAKE_MACOSX_RPATH=ON

# Step 3: Build libzlink
echo ""
echo "Step 3: Building libzlink for ${ARCH}..."
make -j"$(sysctl -n hw.ncpu)"

# Step 4: Install
echo ""
echo "Step 4: Installing to output directory..."
make install

# Merge the full `make install` prefix (lib/cmake/zlink/*.cmake, libzlink.a,
# lib/pkgconfig/libzlink.pc, the complete include/ tree) into the output
# directory. This is additive: it sits alongside the flat libzlink.dylib /
# include/*.h files the steps below produce, which existing consumers
# (fetch-release.sh, node/java prebuild downloads, framework CI) still read
# from the archive root.
echo ""
echo "Step 4b: Merging install prefix into output directory..."
cp -a install/. "$REPO_ROOT/$OUTPUT_DIR/"

# The QUIC client that connectors load for udp:// endpoints. It goes in before the
# signing pass below, because installing rewrites its rpath.
echo ""
echo "Step 4c: Building and installing the QUIC client..."
cmake -S "$REPO_ROOT/core/quic-client" -B quic-client -DCMAKE_BUILD_TYPE="$BUILD_TYPE" \
    "${CMAKE_ARCH_FLAGS[@]}" -DZLINK_CLIENT_OPENSSL_ROOT="$QUIC_OPENSSL_PREFIX"
cmake --build quic-client --parallel "$(sysctl -n hw.ncpu)"
cmake --install quic-client --prefix "$REPO_ROOT/$OUTPUT_DIR"

# The macOS release owns its complete runtime closure. Keep the versioned Core
# dylib and its relative symlinks together, bundle Homebrew OpenSSL, rewrite
# every non-system load command to the sibling in lib/, then re-sign every
# modified Mach-O file.
PACKAGE_LIB="$REPO_ROOT/$OUTPUT_DIR/lib"
DYLIB_FILE=$(find "$PACKAGE_LIB" -type f -name "libzlink.[0-9]*.dylib" | head -n 1)
OPENSSL_SSL="$OPENSSL_ROOT_DIR/lib/libssl.3.dylib"
OPENSSL_CRYPTO="$OPENSSL_ROOT_DIR/lib/libcrypto.3.dylib"

if [ ! -f "$OPENSSL_SSL" ] || [ ! -f "$OPENSSL_CRYPTO" ]; then
    echo "Error: OpenSSL runtime closure is missing under $OPENSSL_ROOT_DIR/lib" >&2
    exit 1
fi
cp -a "$OPENSSL_SSL" "$OPENSSL_CRYPTO" "$PACKAGE_LIB/"

if [ -n "$DYLIB_FILE" ]; then
    TARGET_DYLIB="$REPO_ROOT/$OUTPUT_DIR/libzlink.dylib"
    # The Core dylib keeps an @rpath install name: a consumer links it through its
    # own rpath (lib/), while the OpenSSL siblings inside lib/ resolve via @loader_path.
    install_name_tool -id "@rpath/libzlink.0.dylib" "$DYLIB_FILE"

    for binary in "$DYLIB_FILE" "$PACKAGE_LIB/libssl.3.dylib" "$PACKAGE_LIB/libcrypto.3.dylib"; do
        while IFS= read -r dependency; do
            case "$(basename "$dependency")" in
                libssl.3.dylib|libcrypto.3.dylib)
                    install_name_tool -change "$dependency" \
                        "@loader_path/$(basename "$dependency")" "$binary"
                    ;;
            esac
        done < <(otool -L "$binary" | tail -n +2 | sed 's/^[[:space:]]*//' | cut -d' ' -f1)
    done
    install_name_tool -id "@loader_path/libssl.3.dylib" "$PACKAGE_LIB/libssl.3.dylib"
    install_name_tool -id "@loader_path/libcrypto.3.dylib" "$PACKAGE_LIB/libcrypto.3.dylib"

    # CMake records its absolute install directory as LC_RPATH. The archive has
    # no fixed install prefix, so every packaged dylib resolves its siblings
    # from the loader's directory instead.
    for binary in "$DYLIB_FILE" "$PACKAGE_LIB/libssl.3.dylib" "$PACKAGE_LIB/libcrypto.3.dylib"; do
        rpaths="$(otool -l "$binary" | macos_rpaths)"
        while IFS= read -r rpath; do
            [ -n "$rpath" ] || continue
            install_name_tool -delete_rpath "$rpath" "$binary"
        done <<< "$rpaths"
        install_name_tool -add_rpath "@loader_path" "$binary"
    done

    for binary in "$DYLIB_FILE" "$PACKAGE_LIB/libssl.3.dylib" "$PACKAGE_LIB/libcrypto.3.dylib"; do
        verify_built_macos_rpath "$binary"
    done

    ln -sfn "lib/libzlink.0.dylib" "$TARGET_DYLIB"
    echo "Packaged relocatable runtime closure in: $PACKAGE_LIB"
else
    echo "Error: libzlink.dylib not found!"
    exit 1
fi

# Sign every packaged dylib after all install-name edits and merges. Some
# architectures link with an ad hoc signature automatically and others do not.
while IFS= read -r -d '' binary; do
    codesign --force --sign - "$binary"
done < <(find "$PACKAGE_LIB" -type f -name '*.dylib' -print0)

# The client exports only its C ABI and links OpenSSL statically.
QUIC_CLIENT_DYLIB="$PACKAGE_LIB/libzlink_quic_client.dylib"
verify_built_macos_rpath "$QUIC_CLIENT_DYLIB"
nm -gUj "$QUIC_CLIENT_DYLIB" | sort > quic-client/package.exports
diff -u <(sort quic-client/zlink_quic_client.exp) quic-client/package.exports
if otool -L "$QUIC_CLIENT_DYLIB" | grep -E 'lib(ssl|crypto)'; then
    echo "Error: $QUIC_CLIENT_DYLIB must link OpenSSL statically" >&2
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

# Step 5: Run tests (if enabled)
if [ "$RUN_TESTS" = "ON" ]; then
    echo ""
    echo "Step 5: Running tests..."
    cd "$BUILD_DIR"

    # Build test executables
    make -j"$(sysctl -n hw.ncpu)"

    # Run tests with ctest. Tests labelled "serial" are run one at a time
    # (they share ports and timing budgets); the rest run in parallel. Any
    # failure fails the build, like the Linux and Windows CI jobs.
    CTEST_JOBS="$(sysctl -n hw.ncpu)"
    # Default per-test limit for tests without their own TIMEOUT property: about twice the
    # slowest passing test on the macOS Intel runner (26 s, test_router_reciprocal_handover_lanes,
    # runs 49116722160 and 49138777834). A stalled test fails alone instead of holding the job.
    CTEST_DEFAULT_TIMEOUT_SECONDS=60
    CTEST_COMMON=(--output-on-failure --timeout "${CTEST_DEFAULT_TIMEOUT_SECONDS}")
    if [ -n "${ZLINK_CTEST_EXCLUDE_REGEX:-}" ]; then
        echo "Excluding tests matching regex: ${ZLINK_CTEST_EXCLUDE_REGEX}"
        CTEST_COMMON+=(--exclude-regex "${ZLINK_CTEST_EXCLUDE_REGEX}")
    fi
    ctest "${CTEST_COMMON[@]}" -L serial -j1 || {
        echo "Serial tests failed (see Testing/Temporary/LastTestsFailed.log)."
        exit 1
    }
    ctest "${CTEST_COMMON[@]}" -LE serial "-j${CTEST_JOBS}" || {
        echo "Parallel tests failed (see Testing/Temporary/LastTestsFailed.log)."
        exit 1
    }
    ctest --test-dir quic-client --no-tests=error --output-on-failure

    cd "$REPO_ROOT"
fi

# Step 6: Verify build
echo ""
echo "Step 6: Verifying build for ${ARCH}..."
FINAL_DYLIB="$OUTPUT_DIR/libzlink.dylib"

if [ -f "$FINAL_DYLIB" ]; then
    echo "File size: $(stat -f%z "$FINAL_DYLIB") bytes"

    # Verify architecture
    echo "Architecture verification:"
    lipo -info "$FINAL_DYLIB"

    if [ "$CROSS_BUILD" = 1 ]; then
        # verify-package.sh compiles and runs a consumer, which a ${HOST_ARCH}
        # host cannot do for ${ARCH}. Check what does not need execution: every
        # packaged Mach-O is ${ARCH}, and its dependencies are system libraries
        # or siblings in lib/ (the relocatable closure verify-package.sh checks).
        for binary in "$OUTPUT_DIR"/lib/*.dylib; do
            [ -L "$binary" ] && continue
            if ! has_arch "$binary"; then
                echo "Error: $binary is $(lipo -archs "$binary"), not ${ARCH}" >&2
                exit 1
            fi
            install_name="$(otool -D "$binary" | tail -n +2 | head -n1)"
            while IFS= read -r dependency; do
                [ "$dependency" = "$install_name" ] && continue
                case "$dependency" in
                    /usr/lib/*|/System/Library/*|@loader_path/*) ;;
                    *)
                        echo "Error: non-relocatable dependency in $binary: $dependency" >&2
                        exit 1
                        ;;
                esac
            done < <(otool -L "$binary" | tail -n +2 | sed 's/^[[:space:]]*//' | cut -d' ' -f1)
            codesign --verify --strict "$binary"
        done
        echo "Cross build: skipped verify-package.sh (it runs a ${ARCH} consumer); checked architecture, dependencies and signatures."
    else
        bash scripts/local-package/core/verify-package.sh \
            --prefix "$REPO_ROOT/$OUTPUT_DIR"
    fi

    echo ""
    echo "==================================="
    echo "Build completed successfully!"
    echo "Output: $FINAL_DYLIB"
    echo "==================================="
else
    echo "Error: Build failed - $FINAL_DYLIB not found"
    exit 1
fi
