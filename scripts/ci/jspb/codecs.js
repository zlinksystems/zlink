// Prints what the MessagePack codec and the HTTP client JSON do with a Protobuf message inside a record.
const http = require('node:http');
const root = '../../../framework/languages/node/';
const { createPbjsFixture } = require(root + 'test/contract/helpers/pbjs-fixture');
const msgpack = require(root + 'packages/framework-codec-msgpack/dist');
const httpClient = require(root + 'packages/http-client/dist');
const before = require(root + 'packages/stream-wire/dist/internal/framework-json-v1-before.js');
(async () => {
  const cleanup = [];
  const generate = createPbjsFixture({ after: (f) => cleanup.push(f) });
  const protobuf = require(root + 'node_modules/protobufjs');
  const reflection = protobuf.parse('syntax = "proto3"; message Kept { repeated uint32 ids = 1; oneof choice { string text = 2; uint32 number = 3; } bytes raw = 4; uint64 big = 5; }').root.lookupType('Kept').ctor;
  const classes = {
    reflection,
    'static default': require(generate('a.js')).zlink.codec.generated.Kept,
    'static --no-convert': require(generate('b.js', ['--no-convert'])).zlink.codec.generated.Kept
  };
  const bodies = [];
  const server = http.createServer((request, response) => {
    let text = ''; request.on('data', (c) => (text += c)); request.on('end', () => { bodies.push(text); response.setHeader('content-type', 'application/json'); response.end('{}'); });
  }).listen(0, '127.0.0.1');
  await new Promise((r) => server.once('listening', r));
  console.log('@@HTTPAPI', Object.keys(httpClient).join(','));
  for (const [name, Kept] of Object.entries(classes)) {
    const message = new Kept(name === 'reflection' ? { ids: [1, 2], text: 'kept', raw: Uint8Array.of(1), big: 7 } : { ids: [1, 2], text: 'kept' });
    const empty = new Kept({});
    try { console.log(`@@BEFORE node ${name}: ${before.stringifyFrameworkJsonV1({ body: message })}`); } catch (e) { console.log(`@@BEFORE node ${name}: ${e.name} ${e.message}`); }
    const show = (v) => JSON.stringify(v, (k, x) => (x instanceof Uint8Array ? `bytes(${[...x]})` : typeof x === 'bigint' ? `${x}n` : x));
    try { console.log(`@@MSGPACK ${name}: record -> ${show(msgpack.decodeMessagePack(msgpack.encodeMessagePack({ body: message })))} ; itself -> ${show(msgpack.decodeMessagePack(msgpack.encodeMessagePack(message)))} ; empty -> ${show(msgpack.decodeMessagePack(msgpack.encodeMessagePack({ body: empty })))}`); } catch (e) { console.log(`@@MSGPACK ${name}: ${e.name} ${e.message}`); }
    try {
      
      const builder = httpClient.ZLinkHttpClient.create(`http://127.0.0.1:${server.address().port}`);
      const client = typeof builder.build === 'function' ? builder.build() : builder;
      await client.post('/x').body({ body: message }).submit();
      console.log(`@@HTTP node ${name}: no error, body=${bodies.at(-1)}`);
      await client.close?.();
    } catch (e) { console.log(`@@HTTP node ${name}: ${e.name} ${e.message}`); }
  }
  server.close(); for (const f of cleanup) f();
})().catch((e) => { console.error('@@PROBE FAILED', e); process.exitCode = 1; });
