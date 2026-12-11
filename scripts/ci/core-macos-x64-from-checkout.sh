#!/usr/bin/env bash
# Builds Core for macOS x86_64 from this checkout and prints its install prefix.
#
# Core publishes no macOS Intel release (fetch-release.sh supports macos-arm64 only). The GitHub-hosted
# arm64 macOS runners have not picked up jobs since 2026-12-10 ("not acquired"), so the framework macOS
# cells run on macos-15-intel against this build. Return them to macos-arm64 and the release archive once
# macos-15 is assigned again, and delete this script.
set -eo pipefail
command -v brew >/dev/null 2>&1 && { brew list openssl@3 >/dev/null 2>&1 || brew install openssl@3 >&2; }
# build.sh logs to stdout; keep it off this script's output, which is the prefix only.
bash core/builds/macos/build.sh x86_64 OFF >&2
echo "${PWD}/core/dist/macos-x86_64"
