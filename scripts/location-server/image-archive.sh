#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Usage: image-archive.sh FILE
# Builds the server image of this checkout for this computer and saves it for `docker load`. Checks that
# run before the image is published use it.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
file=${1:?file required}
image=$(bash "$root/scripts/location-server/image-name.sh")
bash "$root/scripts/wire/fetch-wire.sh"
LOCATION_SERVER_VERSION=${image##*:} bash "$root/scripts/location-server/image.sh" "$image"
mkdir -p "$(dirname "$file")"
docker save "$image" | gzip > "$file"
