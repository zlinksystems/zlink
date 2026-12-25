#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Prints the name of the server image of this checkout: its version is in framework/location-server/VERSION.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
version=$(sed -n 's/^ZLINK_LOCATION_SERVER_VERSION=//p' "$root/framework/location-server/VERSION")
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo 'Invalid version in framework/location-server/VERSION' >&2; exit 1; }
echo "ghcr.io/zlinksystems/zlink-location:$version"
