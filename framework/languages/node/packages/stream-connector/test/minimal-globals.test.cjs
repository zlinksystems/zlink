const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const test = require('node:test');
const { pathToFileURL } = require('node:url');

const packages = path.resolve(__dirname, '../..');
const bundle = (file) => JSON.stringify(pathToFileURL(path.join(packages, file)).href);

// The public bundles in a process whose globals are those of Hermes in React Native.
const script = (globals) => `
  import assert from 'node:assert/strict';
  ${globals}
  const before = Object.getOwnPropertyNames(globalThis).sort();
  const connector = await import(${bundle('stream-connector/dist/browser/index.mjs')});
  const msgpack = await import(${bundle('framework-codec-msgpack/dist/browser/index.mjs')});
  const protobuf = await import(${bundle('framework-codec-protobuf/dist/browser/index.mjs')});
  assert.deepEqual(Object.getOwnPropertyNames(globalThis).sort(), before);

  const value = { text: '안녕하세요 👋🏽 '.repeat(100) };
  assert.deepEqual(connector.fromJson(connector.toJson(value)), value);
  assert.deepEqual(msgpack.fromMsgPack(msgpack.toMsgPack(value)), value);
  class Message {
    static encode() { return { finish: () => Uint8Array.of(1) }; }
    static decode(bytes) { return bytes[0]; }
  }
  assert.equal(protobuf.fromProto(protobuf.toProto(new Message(), Message), Message), 1);
  assert.throws(() =>
    connector.fromJson({ codec: connector.ZlinkStreamCodec.Json, payload: Uint8Array.of(0x22, 0xff, 0x22) })
  );

  const create = (endpoint) => connector.zlinkStreamConnectorFactory.create({ endpoint });
  await create('wss://zlink.invalid:4000/stream').close();
  assert.throws(() => create('http://zlink.invalid'), connector.ZlinkStreamException);
  assert.throws(() => create('ws://zlink.invalid:99999'), connector.ZlinkStreamException);
`;

const variants = {
  'without TextDecoder and URL': 'delete globalThis.TextDecoder; delete globalThis.URL;',
  'with a TextDecoder that ignores its options and a URL that accepts everything': `
    const Standard = globalThis.TextDecoder;
    globalThis.TextDecoder = class { decode(bytes) { return new Standard().decode(bytes); } };
    globalThis.URL = class { constructor(url) { this.href = url; } };`
};

for (const [name, globals] of Object.entries(variants)) {
  test(`the public bundles load and round-trip ${name}`, () => {
    execFileSync(process.execPath, ['--input-type=module', '-e', script(globals)], {
      stdio: ['ignore', 'inherit', 'inherit']
    });
  });
}
