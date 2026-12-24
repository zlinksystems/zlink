#!/usr/bin/env bash
# Installs a packed @zlink-systems/zlink into an empty folder and runs the request/reply sample
# there with nothing but the installed package.
# Usage: verify_package_install.sh <package.tgz> <compiled samples directory>
set -euo pipefail

[[ -f "$1" ]] || { echo "Package not found: $1" >&2; exit 2; }
package="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
samples="$(cd "$2" && pwd)"
work="$(mktemp -d)"
trap 'cd /; rm -rf "${work}"' EXIT
cp "${samples}/request_reply_sample.js" "${samples}/sample_support.js" "${work}/"
cd "${work}"

# Everything the dynamic loader or native_load_paths.ts would take a library from.
unset LD_LIBRARY_PATH DYLD_LIBRARY_PATH ZLINK_LIBRARY_PATH ZLINK_CORE_PREFIX ZLINK_OPENSSL_BIN OPENSSL_BIN
npm init -y >/dev/null
npm install --no-audit --no-fund --foreground-scripts "${package}"
# install.js compiles the addon when the package has no prebuild for this platform.
if [[ -e node_modules/@zlink-systems/zlink/build ]]; then
  echo "The package was compiled on install; it has no prebuild for this platform" >&2
  exit 1
fi
node request_reply_sample.js
