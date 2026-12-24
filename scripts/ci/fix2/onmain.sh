#!/usr/bin/env bash
# fix2: replaces the runner checkout by main plus dn-stop.patch only
set -euo pipefail
cp -r scripts/ci/fix2 "$RUNNER_TEMP/fix2"
git fetch -q --depth 1 origin 15dff528049a574bc0317e99b9791449604f7081
git checkout -q --force 15dff528049a574bc0317e99b9791449604f7081
mkdir -p scripts/ci/fix2 && cp -r "$RUNNER_TEMP/fix2/." scripts/ci/fix2/
git apply scripts/ci/fix2/alone/dn-stop.patch
echo "@@TREE $(git rev-parse HEAD) changed: $(git status --short -- framework | tr '\n' ' ')"
