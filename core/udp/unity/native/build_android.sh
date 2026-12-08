#!/bin/sh
# usage: build_android.sh <out_dir>   (Unity 6000.0.83f1 NDK, arm64-v8a, 16 KB pages)
set -e
# Set ANDROID_NDK_HOME to use a standalone NDK.
U="${UNITY_ANDROID_PLAYER:-C:/Program Files/Unity/Hub/Editor/6000.0.83f1/Editor/Data/PlaybackEngines/AndroidPlayer}"
NDK="${ANDROID_NDK_HOME:-$U/NDK}"
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="${1:?out dir}"
NINJA="${NINJA:-ninja}"
cmake -S "$HERE" -B "$OUT" -G Ninja -DCMAKE_MAKE_PROGRAM="$NINJA" -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE="$NDK/build/cmake/android.toolchain.cmake" -DANDROID_ABI=arm64-v8a \
  -DANDROID_PLATFORM=android-26 -DANDROID_STL=c++_static
cmake --build "$OUT" --target zlink_udp_client
