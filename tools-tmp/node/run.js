// node run.js <seconds> <big at once> <one|two>: ClientServer channel, 1400 KiB and 1 KiB answers; how long the event loop stood still.
require('reflect-metadata');
const { Injectable, Module } = require('@nestjs/common'); const { NestFactory } = require('@nestjs/core'); const nestjs = require('@zlink-systems/nestjs');
const { fork } = require('node:child_process'); const net = require('node:net');
const [seconds, bigs, mode, role, portArg] = [+process.argv[2], +process.argv[3], process.argv[4], process.argv[5] ?? 'main', +process.argv[6]];
class Ask { constructor(size) { this.size = size; } }
const now = () => performance.now(); const text = 'x'.repeat(1400 * 1024);
let last = 0, longest = 0, over = [0, 0, 0]; setInterval(() => { const t = now(); if (last) { const d = t - last - 5; longest = Math.max(longest, d); if (d > 100) over[0]++; if (d > 500) over[1]++; if (d > 900) over[2]++; } last = t; }, 5);
const loop = () => `${role} loop: longest stop ${longest.toFixed(0)} ms, over 100/500/900 ms ${over.join('/')}`;
let failed = 0; const why = new Map();
class Handler { async handle(r) { return { text: r.size > 9999 ? text : 'x'.repeat(r.size) }; } } Injectable()(Handler);
const make = async (server, client, port) => {
  class M {}
  Module({ imports: [nestjs.ZLinkModule.forRootFactory({ useFactory: () => { const b = nestjs.zlinkFramework(); const c = b.addClientServerChannel('a');
    if (server) c.server().listen(port).setBindHost('127.0.0.1').setAdvertiseHost('127.0.0.1').addRequestHandler('Ask', Handler);
    if (client) c.client().connect(`tcp://127.0.0.1:${port}`); return b.build(); } })], providers: server ? [Handler] : [] })(M);
  return NestFactory.createApplicationContext(M, { logger: ['error'], abortOnError: false });
};
process.on('unhandledRejection', (e) => { console.log('unhandled', String(e).slice(0, 200)); });
(async () => {
  if (role === 'server') { await make(true, false, portArg); process.send('ready'); process.on('message', (m) => { if (m === 'start') { last = 0; longest = 0; over = [0, 0, 0]; } else { process.send(loop()); } }); return; }
  const port = await new Promise((r) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => r(p)); }); });
  let child; if (mode === 'two') { child = fork(__filename, [seconds, bigs, mode, 'server', port]); await new Promise((r) => child.once('message', r)); }
  const app = await make(mode === 'one', true, port); const client = app.get(nestjs.ZLINK_ROUTE_CLIENT, { strict: false });
  await new Promise((r) => setTimeout(r, 1500)); last = 0; longest = 0; over = [0, 0, 0]; child?.send('start');
  const end = now() + seconds * 1000; let big = 0, small = 0, slowest = 0;
  const one = async (size) => { while (now() < end) { const t = now(); try { const a = await client.requestToChannel('a', new Ask(size)).timeout(20000).submit(); if (a.text.length !== size) throw new Error('length'); size > 9999 ? big++ : small++; } catch (e) { failed++; const k = String(e.message ?? e).slice(0, 140); why.set(k, (why.get(k) ?? 0) + 1); await new Promise((r) => setTimeout(r, 50)); } slowest = Math.max(slowest, now() - t); } };
  await Promise.race([Promise.all([...Array(bigs).fill(1400 * 1024), ...Array(8).fill(1024)].map(one)), new Promise((r) => setTimeout(r, seconds * 1000 + 10000))]);
  const server = child ? await new Promise((r) => { child.once('message', r); child.send('stop'); }) : '';
  console.log(`RESULT ${mode} process x${bigs}: big ${big}, small ${small}, failed ${failed}, slowest answer ${slowest.toFixed(0)} ms; ${loop()}; ${server}`); for (const [k, n] of why) console.log(`  ${n} x ${k}`);
  child?.kill(); process.exit(0);
})();
