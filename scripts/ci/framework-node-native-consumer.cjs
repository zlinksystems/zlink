// Opens a connect token with the @zlink-systems/framework package installed in the current folder,
// using only the native files that the package carries.
// Usage: node framework-node-native-consumer.cjs <native folder name> <contract test issuer addon>
const assert = require('node:assert/strict');
const { copyFileSync, cpSync } = require('node:fs');
const { join, resolve } = require('node:path');

const [folder, issuerAddon] = process.argv.slice(2);
const installed = resolve('node_modules/@zlink-systems/framework');
const protocolId = 7n;
const clientId = 42n;
const key = Buffer.alloc(32, 11);
const spotAddress = '127.0.0.1:34600';

assert.equal(process.env.ZLINK_UDP_NATIVE_DIR, undefined);
// The opener loads the packaged files before the copy below exists. A loader reuses a library that
// is already loaded under the same name, so the other order would hide a missing packaged issuer.
const { ConnectTokenOpener } = require(
  join(installed, 'dist/runtime/streams/connect-token-opener.js')
);
const opener = new ConnectTokenOpener(protocolId, key, undefined);

// The framework only opens tokens. The test issuer addon makes one with a copy of the packaged issuer.
cpSync(join(installed, 'native', folder), 'issuer', { recursive: true });
copyFileSync(issuerAddon, 'issuer/zlink_connect_token_test_issuer.node');
const { issue } = require(resolve('issuer/zlink_connect_token_test_issuer.node'));
const userData = Buffer.alloc(13);
userData.writeBigUInt64LE(BigInt(Math.floor(Date.now() / 1000)));
userData.writeUInt16LE(3, 8);
userData.write('abc', 10);
const token = issue(protocolId, clientId, spotAddress, userData, 30, key);

const opened = opener.open(token);
assert.equal(opened?.clientId, clientId);
assert.equal(opened.spotAddress, spotAddress);
assert.equal(Buffer.from(opened.applicationData).toString(), 'abc');
token[100] ^= 1;
assert.equal(opener.open(token), undefined);

const libraries = process.report
  .getReport()
  .sharedObjects.filter((path) => /zlink|crypto|ssl/i.test(path));
console.log(
  `opened a connect token on ${process.platform}-${process.arch} with:\n${libraries.join('\n')}`
);
