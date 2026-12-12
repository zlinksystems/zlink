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
prefix="${PWD}/core/dist/macos-x86_64"
version="$(sed -n 's/^LIBZLINK_VERSION=//p' VERSION)"
runtime_path="lib/libzlink.0.dylib"
PREFIX="$prefix" VERSION="$version" RUNTIME_PATH="$runtime_path" \
  SOURCE_SHA="$(git rev-parse HEAD)" DIRTY=false TAG="local/checkout" \
  RUNTIME_SONAME="@rpath/libzlink.0.dylib" node <<'NODE'
// Match the local Core prefix provenance format; release checksums do not apply to checkout builds.
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

const root = process.env.PREFIX;
const runtimePath = process.env.RUNTIME_PATH;
const files = [];
function walk(directory) {
  for (const entry of fs.readdirSync(directory, {withFileTypes: true})) {
    const full = path.join(directory, entry.name);
    if (entry.isDirectory()) walk(full);
    else if (entry.isFile()) {
      files.push({
        path: path.relative(root, full).split(path.sep).join('/'),
        sha256: crypto.createHash('sha256').update(fs.readFileSync(full)).digest('hex'),
      });
    }
  }
}
walk(root);
files.sort((a, b) => a.path.localeCompare(b.path, 'en'));
const runtime = path.join(root, runtimePath);
const manifest = {
  schema: 1,
  package: 'zlink-core',
  version: process.env.VERSION,
  abiMajor: 0,
  runtime: {
    path: runtimePath,
    sha256: crypto.createHash('sha256').update(fs.readFileSync(runtime)).digest('hex'),
    soname: process.env.RUNTIME_SONAME || null,
  },
  source: {revision: process.env.SOURCE_SHA, dirty: process.env.DIRTY === 'true'},
  release: {tag: process.env.TAG, checksumsSha256: null},
  files,
};
const destination = path.join(root, 'share', 'zlink');
fs.mkdirSync(destination, {recursive: true});
fs.writeFileSync(path.join(destination, 'core-package-provenance.json'), `${JSON.stringify(manifest, null, 2)}\n`);
NODE
echo "$prefix"
