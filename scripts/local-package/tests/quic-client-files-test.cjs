#!/usr/bin/env node
// Checks the QUIC client files of a Core package against its source archive, offline.
// usage: node --test quic-client-files-test.cjs
'use strict';
const assert = require('node:assert/strict');
const {spawnSync} = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const {after, test} = require('node:test');
const zlib = require('node:zlib');

const root = path.resolve(__dirname, '../../..');
const script = path.join(root, 'scripts/local-package/core/quic-client-files.cjs');
const {source, files} = require('../core/quic-client-files.json');
const coreHeader = 'core/include/zlink.h';
const base = fs.mkdtempSync(path.join(os.tmpdir(), 'quic-client-files-'));
after(() => fs.rmSync(base, {recursive: true, force: true}));

let count = 0;
function tree(names) {
  const directory = path.join(base, String(++count));
  fs.mkdirSync(directory);
  for (const name of names) {
    fs.mkdirSync(path.dirname(path.join(directory, name)), {recursive: true});
    fs.writeFileSync(path.join(directory, name), 'fixture\n');
  }
  return directory;
}
function archive(names) {
  const directory = tree(names);
  const tar = spawnSync('tar', ['-cf', '-', ...names], {cwd: directory});
  assert.equal(tar.status, 0, String(tar.stderr));
  fs.writeFileSync(`${directory}.tar.gz`, zlib.gzipSync(tar.stdout));
  return `${directory}.tar.gz`;
}
function check(prefix, platform, sourceArchive) {
  return spawnSync(process.execPath, [script, prefix, platform, sourceArchive], {encoding: 'utf8'});
}
const withClient = archive([coreHeader, source]);
const withoutClient = archive([coreHeader]);

test('the source file that marks the QUIC client is in this repository', () => {
  assert.ok(fs.existsSync(path.join(root, source)), source);
  assert.ok(fs.existsSync(path.join(root, coreHeader)), coreHeader);
});

for (const [platform, names] of Object.entries(files)) {
  test(`${platform}: source with the client needs every file`, () => {
    const complete = check(tree(names), platform, withClient);
    assert.equal(complete.status, 0, complete.stderr);
    for (const missing of names) {
      const result = check(tree(names.filter((name) => name !== missing)), platform, withClient);
      assert.equal(result.status, 1, `${missing}: ${result.stdout}`);
      assert.ok(result.stderr.includes(`lacks QUIC client files: ${missing} (`), result.stderr);
    }
    assert.equal(check(tree([]), platform, withClient).status, 1);
  });

  test(`${platform}: source without the client passes with the reason and allows no file`, () => {
    const result = check(tree([]), platform, withoutClient);
    assert.equal(result.status, 0, result.stderr);
    assert.ok(result.stdout.includes(`has no ${source}`), result.stdout);
    assert.equal(check(tree(names.slice(0, 1)), platform, withoutClient).status, 1);
  });
}

test('unknown source fails, whatever the package has', () => {
  const [platform, names] = Object.entries(files)[0];
  const whole = fs.readFileSync(withoutClient);
  const truncated = path.join(base, 'truncated.tar.gz');
  // Without its last bytes the archive still lists every member, and none is the QUIC client.
  fs.writeFileSync(truncated, whole.subarray(0, whole.length - 8));
  for (const unknown of [path.join(base, 'absent.tar.gz'), truncated, archive(['README.md'])]) {
    for (const prefix of [tree([]), tree(names)]) {
      const result = check(prefix, platform, unknown);
      assert.equal(result.status, 1, `${unknown}: ${result.stdout}`);
      assert.match(result.stderr, /Cannot tell whether the Core source has the QUIC client/);
    }
  }
});
