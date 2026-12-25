#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
# Usage: image-digest.sh IMAGE
# Prints the digest of an image in the registry. Exit 1: the registry does not have it, or does not show
# it to this login (a private package looks the same). Exit 2: the registry gave no usable answer.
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
if grep -Eq '(: not found|403 Forbidden)$' "$error"; then
  echo "$image is not published, or this login may not read it" >&2
  exit 1
fi
exit 2
