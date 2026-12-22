#!/usr/bin/env node
// SPDX-License-Identifier: MPL-2.0
// usage: quic-client-files.cjs <Core prefix> <Core version> <platform>
// Prints "present" or "absent" for the QUIC client in a Core package. Fails when the package
// has only some of its files, or lacks them although its version must ship them.
// quic-client-files.json owns the version and the file list (also read by windows-x64-contract.ps1).
'use strict';
const fs = require('node:fs');
const path = require('node:path');

const [prefix, version, platform] = process.argv.slice(2);
const {requiredSince, files} = require('./quic-client-files.json');
if (process.argv.length !== 5 || !/^\d+\.\d+\.\d+$/.test(version) || !files[platform]) {
  console.error('usage: quic-client-files.cjs <Core prefix> <MAJOR.MINOR.PATCH> <platform>');
  process.exit(2);
}
if (!fs.existsSync(prefix)) {
  console.error(`Core prefix does not exist: ${prefix}`);
  process.exit(2);
}
const parts = (value) => value.split('.').map(Number);
const compare = (a, b) => a[0] - b[0] || a[1] - b[1] || a[2] - b[2];
const isFile = (file) => fs.statSync(path.join(prefix, file), {throwIfNoEntry: false})?.size > 0;
const missing = files[platform].filter((file) => !isFile(file));
const required = compare(parts(version), parts(requiredSince)) >= 0;
if (missing.length && (required || missing.length < files[platform].length)) {
  console.error(`Core ${version} ${platform} lacks QUIC client files: ${missing.join(', ')}`);
  process.exit(1);
}
console.log(missing.length ? 'absent' : 'present');
