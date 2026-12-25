#!/usr/bin/env node
// SPDX-License-Identifier: MPL-2.0
//
// Usage: verify_prebuilds.js [<platform>-<arch>...]
// Checks prebuilds/. Every named platform must be there; without names, every release platform.

'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

const packageRoot = path.resolve(__dirname, '..');
const prebuildRoot = path.join(packageRoot, 'prebuilds');
const packageVersion = JSON.parse(
  fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')
).version;
const provenancePath = path.join(packageRoot, 'provenance', 'core-package-provenance.json');
const provenance = fs.existsSync(provenancePath)
  ? JSON.parse(fs.readFileSync(provenancePath, 'utf8'))
  : undefined;
const coreVersion = process.env.ZLINK_CORE_VERSION || provenance?.version;
if (!coreVersion || !/^\d+\.\d+\.\d+$/.test(coreVersion)) {
  throw new Error('Core 1.34.3 package provenance or ZLINK_CORE_VERSION=X.Y.Z is required');
}
if (
  process.env.ZLINK_CORE_VERSION &&
  provenance?.version &&
  process.env.ZLINK_CORE_VERSION !== provenance.version
) {
  throw new Error(
    `ZLINK_CORE_VERSION=${process.env.ZLINK_CORE_VERSION} does not match provenance=${provenance.version}`
  );
}
const coreMajor = Number(provenance?.abiMajor ?? 0);
if (coreMajor !== 0)
  throw new Error(`prebuild verification requires Core ABI 0, found ${coreMajor}`);

function fail(message) {
  throw new Error(message);
}

function commandOutput(command, args) {
  // objdump prints every export of a DLL; libcrypto alone exceeds the default 1 MiB.
  return execFileSync(command, args, { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });
}

// The release platforms of the repository, in Node's names.
function releasePlatforms() {
  const list = path.resolve(
    packageRoot, '../../framework/languages/cpp/packaging/prebuilt-platforms.json');
  return JSON.parse(fs.readFileSync(list, 'utf8')).include.map(({ platform }) =>
    platform.replace(/^macos-/, 'darwin-').replace(/^windows-/, 'win32-'));
}

function fileDescription(target) {
  return commandOutput('file', [target]).trim();
}

function readElfDynamic(target) {
  return commandOutput('readelf', ['-d', target]);
}

function readPeImports(target) {
  const output = commandOutput('objdump', ['-p', target]);
  return [...output.matchAll(/DLL Name:\s*([^\r\n]+)/g)]
    .map((match) => match[1].trim())
    .filter(Boolean);
}

// Reads the load commands directly: the check runs on Linux, which has no otool.
function readMachO(target) {
  const LC_LOAD_DYLIB = 0xc;
  const LC_RPATH = 0x8000001c;
  const image = fs.readFileSync(target);
  if (image.readUInt32LE(0) !== 0xfeedfacf) fail(`${target} is not a 64-bit Mach-O file`);
  const found = { dylibs: [], rpaths: [] };
  let offset = 32;
  for (let count = image.readUInt32LE(16); count > 0; count -= 1) {
    const command = image.readUInt32LE(offset);
    const size = image.readUInt32LE(offset + 4);
    if (command === LC_LOAD_DYLIB || command === LC_RPATH) {
      const start = offset + image.readUInt32LE(offset + 8);
      const text = image.toString('utf8', start, offset + size).replace(/\0.*$/s, '');
      (command === LC_RPATH ? found.rpaths : found.dylibs).push(text);
    }
    offset += size;
  }
  return found;
}

function isWindowsSystemDll(name) {
  const normalized = name.toLowerCase();
  return (
    normalized === 'kernel32.dll' ||
    normalized === 'advapi32.dll' ||
    normalized === 'ws2_32.dll' ||
    normalized === 'iphlpapi.dll' ||
    normalized === 'mswsock.dll' ||
    // Windows QoS (qWAVE): the Core UDP transport imports it (zlink.dll, zlink_udp_client.dll).
    normalized === 'qwave.dll' ||
    // OpenSSL (libcrypto) imports these two.
    normalized === 'crypt32.dll' ||
    normalized === 'user32.dll' ||
    normalized === 'libnode.dll' ||
    normalized.startsWith('api-ms-win-')
  );
}

function validateLinux(dir, arch) {
  const addon = path.join(dir, 'zlink.node');
  const dynamic = readElfDynamic(addon);
  const expectedSoname = `libzlink.so.${coreMajor}`;
  if (!dynamic.includes(`Shared library: [${expectedSoname}]`)) {
    fail(`${addon} must depend on ${expectedSoname}`);
  }
  const linkedSonames = [...dynamic.matchAll(/Shared library: \[(libzlink\.so\.\d+)\]/g)].map(
    (match) => match[1]
  );
  if (linkedSonames.some((soname) => soname !== expectedSoname)) {
    fail(`${addon} still depends on a stale libzlink SONAME`);
  }
  if (!dynamic.includes('Library runpath: [$ORIGIN]')) {
    fail(`${addon} must use $ORIGIN runpath`);
  }
  const runtime = path.join(dir, expectedSoname);
  if (!fs.existsSync(runtime) || !fs.lstatSync(runtime).isFile()) {
    fail(`${dir} must contain a regular file named ${expectedSoname}; npm omits symlinks`);
  }
  if (!readElfDynamic(runtime).includes(`Library soname: [${expectedSoname}]`)) {
    fail(`${runtime} must have SONAME ${expectedSoname}`);
  }
  for (const stale of fs.readdirSync(dir)) {
    if (stale.startsWith('libzlink.so') && stale !== expectedSoname) {
      fail(`${dir} contains redundant Core runtime ${stale}`);
    }
  }
  for (const stale of ['libzlink_c.so', 'libzlink_c.so.1', 'libzlink_c.so.1.0.0']) {
    if (fs.existsSync(path.join(dir, stale))) {
      fail(`${dir} contains stale ${stale}`);
    }
  }
  const description = fileDescription(addon);
  if (arch === 'x64' && !description.includes('x86-64')) {
    fail(`${addon} is not x86-64: ${description}`);
  }
  if (arch === 'arm64' && !description.includes('aarch64')) {
    fail(`${addon} is not aarch64: ${description}`);
  }
}

function validateDarwin(dir, arch) {
  const expected = arch === 'arm64' ? 'arm64' : 'x86_64';
  const files = fs.readdirSync(dir).sort();
  for (const name of files) {
    const target = path.join(dir, name);
    const description = fileDescription(target);
    if (!description.includes(expected)) {
      fail(`${target} is not ${expected}: ${description}`);
    }
    for (const dylib of readMachO(target).dylibs) {
      if (dylib.startsWith('/usr/lib/') || dylib.startsWith('/System/')) continue;
      const bundled = /^@(?:rpath|loader_path)\/([^/]+)$/.exec(dylib);
      if (!bundled || !files.includes(bundled[1])) {
        fail(`${target} depends on missing bundled library ${dylib}`);
      }
    }
  }
  const addon = path.join(dir, 'zlink.node');
  const { dylibs, rpaths } = readMachO(addon);
  const core = `@rpath/libzlink.${coreMajor}.dylib`;
  if (!dylibs.includes(core) || !rpaths.includes('@loader_path')) {
    fail(`${addon} must load ${core} with an @loader_path rpath`);
  }
}

function validateWindows(dir, arch) {
  const expected = arch === 'arm64' ? 'Aarch64' : arch === 'x64' ? 'x86-64' : null;
  if (!expected) {
    fail(`unsupported Windows prebuild arch: ${arch}`);
  }

  const bundled = new Set(
    fs
      .readdirSync(dir)
      .filter((name) => name.endsWith('.dll') || name.endsWith('.node'))
      .map((name) => name.toLowerCase())
  );

  for (const name of fs.readdirSync(dir).sort()) {
    if (!name.endsWith('.dll') && !name.endsWith('.node')) continue;
    const target = path.join(dir, name);
    const description = fileDescription(target);
    if (!description.includes(expected)) {
      fail(`${target} is not ${expected}: ${description}`);
    }
    for (const dllName of readPeImports(target)) {
      const normalized = dllName.toLowerCase();
      if (isWindowsSystemDll(normalized)) continue;
      if (!bundled.has(normalized)) {
        fail(`${target} depends on missing bundled DLL ${dllName}`);
      }
    }
  }
}

function validateDir(entry) {
  const dir = path.join(prebuildRoot, entry);
  const addon = path.join(dir, 'zlink.node');
  const [platform, arch] = entry.split('-');
  if (platform === 'linux') {
    validateLinux(dir, arch);
  } else if (platform === 'darwin') {
    validateDarwin(dir, arch);
  } else if (platform === 'win32') {
    validateWindows(dir, arch);
  } else {
    fail(`unsupported prebuild platform directory: ${entry}`);
  }
}

const hasAddon = (entry) => fs.existsSync(path.join(prebuildRoot, entry, 'zlink.node'));
const required = process.argv.length > 2 ? process.argv.slice(2) : releasePlatforms();
const missing = required.filter((entry) => !hasAddon(entry));
if (missing.length > 0) {
  fail(`missing required zlink.node prebuilds: ${missing.join(', ')}`);
}
const entries = fs.readdirSync(prebuildRoot).filter(hasAddon).sort();

for (const entry of entries) {
  validateDir(entry);
}

console.log(
  `[prebuilds] verified package ${packageVersion} with Core ${coreVersion}: ${entries.join(', ')}`
);
