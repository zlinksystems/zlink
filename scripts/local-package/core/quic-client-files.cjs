#!/usr/bin/env node
// SPDX-License-Identifier: MPL-2.0
// usage: quic-client-files.cjs <Core prefix> <platform> <Core source archive>
// Owns the check of the QUIC client files in a Core package: the package has all of them when the
// source it was released from has the QUIC client, and none of them otherwise. Fails when the
// source cannot be read. The caller has verified the archive against the release provenance.
// quic-client-files.json lists the files and the source file that builds the client.
'use strict';
const {spawnSync} = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');

const [prefix, platform, sourceArchive] = process.argv.slice(2);
const {source, files} = require('./quic-client-files.json');
if (process.argv.length !== 5 || !files[platform]) {
  console.error('usage: quic-client-files.cjs <Core prefix> <platform> <Core source archive>');
  process.exit(2);
}
if (!fs.existsSync(prefix)) {
  console.error(`Core prefix does not exist: ${prefix}`);
  process.exit(2);
}

// tar reads stdin because GNU tar takes "D:" in a path for a remote host.
function sourceMembers() {
  const archive = fs.openSync(sourceArchive, 'r');
  try {
    const tar = spawnSync('tar', ['-tzf', '-'],
      {stdio: [archive, 'pipe', 'inherit'], encoding: 'utf8', maxBuffer: 256 * 1024 * 1024});
    if (tar.error) throw tar.error;
    if (tar.status !== 0) throw new Error(`tar exited with ${tar.status ?? tar.signal}`);
    const members = new Set(tar.stdout.split(/\r?\n/));
    if (!members.has('core/include/zlink.h')) throw new Error('it is not a Core source archive');
    return members;
  } finally {
    fs.closeSync(archive);
  }
}

let sourceHasClient;
try {
  sourceHasClient = sourceMembers().has(source);
} catch (error) {
  console.error(`Cannot tell whether the Core source has the QUIC client: ${sourceArchive}: ${error.message}`);
  process.exit(1);
}
const isFile = (file) => fs.statSync(path.join(prefix, file), {throwIfNoEntry: false})?.size > 0;
const wrong = files[platform].filter((file) => isFile(file) !== sourceHasClient);
const sourceName = path.basename(sourceArchive);
if (wrong.length) {
  console.error(sourceHasClient
    ? `Core ${platform} package lacks QUIC client files: ${wrong.join(', ')} (${sourceName} has ${source})`
    : `Core ${platform} package has QUIC client files that its source cannot build: ${wrong.join(', ')} (${sourceName} has no ${source})`);
  process.exit(1);
}
console.log(sourceHasClient
  ? `Core ${platform} package has every QUIC client file`
  : `Core ${platform} package has no QUIC client: ${sourceName} has no ${source}`);
