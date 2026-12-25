#!/usr/bin/env bash
# Runs the request/reply sample in an empty folder with nothing but the zlink JAR.
# Usage: verify_package_install.sh <zlink jar> <compiled samples directory>
set -euo pipefail

[[ -f "$1" ]] || { echo "Package not found: $1" >&2; exit 2; }
[[ -d "$2" ]] || { echo "Compiled samples not found: $2" >&2; exit 2; }
work="$(mktemp -d)"
trap 'cd /; rm -rf "${work}"' EXIT
cp "$1" "${work}/zlink.jar"
cp -R "$2" "${work}/samples"
cd "${work}"
mkdir home no-libraries

# Everything the dynamic loader or LibraryLoader.java would take a library from.
unset LD_LIBRARY_PATH DYLD_LIBRARY_PATH ZLINK_LIBRARY_PATH ZLINK_JAVA_NATIVE_CACHE
unset ZLINK_OPENSSL_BIN ZLINK_WINDOWS_RUNTIME_BIN
separator=:
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) separator=';' ;; esac
# Without a library path Core can come only from the JAR, which unpacks it under user.home.
java --enable-native-access=ALL-UNNAMED -Duser.home=home -Djava.library.path=no-libraries \
  -cp "zlink.jar${separator}samples" systems.zlink.samples.RequestReplyAsyncSample
echo "Unpacked from the JAR on $(uname -sm):"
find home -type f
