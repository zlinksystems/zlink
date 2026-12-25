#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Usage: image-digest.sh IMAGE
# Prints the digest of an image in the registry. Exit 1: the registry does not have it. Exit 3: the registry
# does not show it to this login; the package is private or does not exist. Exit 2: no usable answer.
set -euo pipefail

image=${1:?image required}
error=$(mktemp)
trap 'rm -f "$error"' EXIT
if digest=$(docker buildx imagetools inspect "$image" --format '{{json .Manifest.Digest}}' 2>"$error"); then
  digest=${digest//\"/}
  [[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "$image: unexpected digest $digest" >&2; exit 2; }
  echo "$digest"
  exit 0
fi
cat "$error" >&2
if grep -q ': not found$' "$error"; then
  echo "$image is not published" >&2
  exit 1
fi
if grep -q '403 Forbidden$' "$error"; then
  echo "$image: the package is private or does not exist" >&2
  exit 3
fi
exit 2
