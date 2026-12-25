#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Usage: publish-image.sh IMAGE DIR
# Publishes the tested images DIR/linux-x64.tar.gz and DIR/linux-arm64.tar.gz as one image and prints its
# digest. A version that is already in the registry stays as it is.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
image=${1:?image required}
directory=${2:?image directory required}

status=0
digest=$(bash "$root/scripts/location-server/image-digest.sh" "$image") || status=$?
case $status in
  0)
    echo "$image is already published; nothing is pushed" >&2
    echo "$digest"
    exit 0
    ;;
  1) ;;
  3) ;;  # before the first image of the package, the registry answers like this; checked again below
  *) exit "$status" ;;
esac

# The version tag comes last and names both images at once, so a run that stops before it has published
# no version and can be repeated.
sources=()
for target in linux-x64:amd64 linux-arm64:arm64; do
  arch=${target#*:}
  loaded=$(docker load -i "$directory/${target%:*}.tar.gz")
  loaded=${loaded##*Loaded image: }
  platform=$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$loaded")
  [[ $platform == "linux/$arch" ]] || { echo "${target%:*}.tar.gz holds an image for $platform" >&2; exit 1; }
  docker tag "$loaded" "$image-$arch"
  docker push "$image-$arch" >&2
  sources+=("$image-$arch")
done

# The package exists now, so only "not published" lets the version tag be written.
status=0
bash "$root/scripts/location-server/image-digest.sh" "$image" >&2 || status=$?
[[ $status == 1 ]] || { echo "$image: cannot tell that this version is unpublished" >&2; exit 2; }
docker buildx imagetools create --tag "$image" "${sources[@]}" >&2
bash "$root/scripts/location-server/image-digest.sh" "$image"
