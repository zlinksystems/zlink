// Encodes with the previous and the current stringifier in turn, 1,000,000 calls each.
const { types } = require('node:util');
const before = require('../../../framework/languages/node/packages/stream-wire/dist/internal/framework-json-v1-before.js');
const after = require('../../../framework/languages/node/packages/stream-wire/dist/internal/json.js');
const b64 = (bytes) => Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('base64');
const line = { sku: 'sku-1', count: 3, price: 1200n };
class Order { constructor() { this.id = 'order-1'; this.seq = 42n; this.kind = 2; this.paid = true; this.first = line; this.lines = [line, line, line]; } }
const L = { type: 'object', properties: { sku: { type: 'string' }, count: { type: 'int32' }, price: { type: 'int64' } }, required: ['sku', 'count', 'price'] };
const schema = { type: 'object', properties: { id: { type: 'string' }, seq: { type: 'int64' }, kind: { type: 'int32' }, paid: { type: 'boolean' }, first: L, lines: { type: 'array', items: L } }, required: ['id', 'seq', 'kind', 'paid', 'first', 'lines'] };
const cases = [['flat record', { id: 'order-1', seq: 42, paid: true }, undefined], ['nested record', new Order(), undefined], ['nested record with schema', new Order(), schema]];
const calls = 50_000, rounds = 20;
for (const [name, value, s] of cases) {
  const run = [before, after].map((m) => m.createFrameworkJsonV1Stringifier(b64, types));
  const ns = [[], []];
  for (let r = 0; r < rounds + 2; r++) for (let turn = 0; turn < 2; turn++) {
    const side = (r + turn) % 2, f = run[side];
    const start = process.hrtime.bigint();
    for (let i = 0; i < calls; i++) f(value, s);
    const each = Number(process.hrtime.bigint() - start) / calls;
    if (r >= 2) ns[side].push(each);
  }
  const m = ns.map((v) => v.sort((a, b) => a - b));
  console.log(`@@COST node${process.versions.node} ${name}: before median ${m[0][10].toFixed(0)} ns min ${m[0][0].toFixed(0)} ns | after median ${m[1][10].toFixed(0)} ns min ${m[1][0].toFixed(0)} ns (1,000,000 calls each)`);
}
