// SPDX-License-Identifier: MPL-2.0

import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import path from 'node:path';

const packagePath = path.resolve(__dirname, '../../dist');

// What a Worker still has open when it ends. Each body runs in workerSource()
// and stores what must stay reachable in `kept`.
const openResources: Record<string, string> = {
  'a bound socket': `
    const socket = z.createRouterSocket(ctx);
    socket.bind('tcp://127.0.0.1:' + port);
    kept.push(socket);`,
  'a readable handler': `
    const socket = z.createRouterSocket(ctx);
    socket.bind('tcp://127.0.0.1:' + port);
    socket.setReadableHandler(() => {});
    kept.push(socket);`,
  'a readable handler closed just before the end': `
    const socket = z.createRouterSocket(ctx);
    socket.bind('tcp://127.0.0.1:' + port);
    socket.setReadableHandler(() => {});
    beforeEnd = () => socket.close();`,
  'an unanswered request': `
    const router = z.createRouterSocket(ctx);
    const dealer = z.createDealerSocket(ctx);
    const poller = z.createPoller();
    router.bind('inproc://worker-exit-request');
    dealer.connect('inproc://worker-exit-request');
    poller.add(dealer, [z.PollEventFlag.PollCompletion], 1);
    dealer.setReadableHandler(() => {});
    kept.push(dealer.request().message('question').timeout(60_000).submit());
    const received = new z.Received();
    router.recv(received);
    kept.push(router, dealer, poller, received);`,
  'a backpressured send': `
    const receiver = z.createPairSocket(ctx);
    const sender = z.createPairSocket(ctx);
    const poller = z.createPoller();
    sender.options.immediate = true;
    sender.options.sendHwm = 512n;
    receiver.options.recvHwm = 512n;
    receiver.bind('inproc://worker-exit-send');
    sender.connect('inproc://worker-exit-send');
    poller.add(sender, [z.PollEventFlag.PollCompletion], 1);
    sender.setReadableHandler(() => {});
    let submission;
    do submission = sender.send().message(Buffer.alloc(64)).submit();
    while (submission.result === z.SubmitResult.Ok);
    kept.push(receiver, sender, poller, submission);`,
  'a poller with a socket, a timer and a monitor': `
    const socket = z.createPairSocket(ctx);
    const monitor = socket.monitorOpen();
    const timer = z.createTimer();
    const poller = z.createPoller();
    const events = z.createPollEvents(3);
    socket.bind('tcp://127.0.0.1:' + port);
    poller.add(socket, [z.PollEventFlag.PollIn], 1);
    poller.add(monitor, [z.PollEventFlag.PollIn], 2);
    poller.add(timer, 3);
    timer.start(1_000_000n, 0n);
    poller.wait(events, 5_000);
    kept.push(socket, monitor, timer, poller, events);`,
};

const workerSource = (body: string): string => `
  const { parentPort, workerData } = require('node:worker_threads');
  const z = require(workerData.packagePath);
  const { port, shared, ending } = workerData;
  const ctx = shared ? z.sharedContext() : z.createContext();
  const kept = globalThis.kept = [];
  let beforeEnd = () => {};
  ${body}
  setTimeout(() => {
    beforeEnd();
    if (ending === 'process.exit') process.exit(0);
    parentPort.on('message', () => {});
    parentPort.postMessage('ready');
  }, 1);
`;

// The Worker dies in a child process: a crash there takes the process down.
interface WorkerEnd {
  readonly body: string;
  readonly shared: boolean;
  readonly ending: string;
}

function runChild(script: string, { body, shared, ending }: WorkerEnd): void {
  const child = spawnSync(process.execPath, ['-e', `
    const { Worker } = require('node:worker_threads');
    const { once } = require('node:events');
    const net = require('node:net');
    const assert = require('node:assert/strict');
    const data = ${JSON.stringify({ packagePath, shared, ending })};
    const workerSource = ${JSON.stringify(workerSource(body))};
    // Below the range that systems hand out to outgoing connections, so that
    // no other process takes the port before the Worker binds it.
    async function freePort() {
      for (;;) {
        const port = 20_000 + Math.floor(Math.random() * 12_000);
        const server = net.createServer().listen(port, '127.0.0.1');
        const free = await new Promise(resolve => {
          server.once('listening', () => resolve(true));
          server.once('error', () => resolve(false));
        });
        if (!free) continue;
        server.close();
        await once(server, 'close');
        return port;
      }
    }
    async function endWorker(port) {
      const worker = new Worker(workerSource, { eval: true, workerData: { ...data, port } });
      const exited = once(worker, 'exit');
      if (data.ending === 'terminate') {
        await once(worker, 'message');
        await worker.terminate();
      }
      await exited;
    }
    (async () => { ${script} })().then(() => process.stdout.write('alive'));
  `], { encoding: 'utf8', timeout: 20_000 });
  assert.equal(child.error, undefined, child.error?.message);
  assert.equal(child.signal, null, `the process died with ${child.signal}`);
  assert.equal(child.status, 0, child.stderr);
  assert.equal(child.stdout, 'alive', child.stderr);
}

for (const [name, body] of Object.entries(openResources)) {
  for (const shared of [false, true]) {
    for (const ending of ['terminate', 'process.exit']) {
      test(`a Worker ended by ${ending} releases ${name} (shared context: ${shared})`, () => {
        runChild(`
          const z = require(data.packagePath);
          for (let round = 0; round < 5; round += 1) {
            const port = await freePort();
            await endWorker(port);
            // The endpoint is free again and new sockets exchange messages.
            const ctx = z.createContext();
            const server = z.createPairSocket(ctx);
            const client = z.createPairSocket(ctx);
            const received = new z.Received();
            server.bind('tcp://127.0.0.1:' + port);
            client.connect('tcp://127.0.0.1:' + port);
            client.send().message('after').submit_sync();
            server.recv(received);
            assert.equal(received.parts[0].getString(), 'after');
            received.close();
            client.close();
            server.close();
            ctx.close();
          }
        `, { body, shared, ending });
      });
    }
  }
}

test('a package that only an ended Worker loaded keeps the process alive', () => {
  runChild(`
    await endWorker(await freePort());
    await new Promise(resolve => setTimeout(resolve, 200));
  `, {
    body: openResources['a readable handler'],
    shared: false,
    ending: 'terminate',
  });
});

for (const shared of [false, true]) {
  test(`messages an unread peer still holds back do not keep a Worker from ending (shared context: ${shared})`, () => {
    runChild(`
      const z = require(data.packagePath);
      const port = await freePort();
      const ctx = z.createContext();
      const peer = z.createPairSocket(ctx);
      peer.options.recvHwm = 65_536n;
      peer.bind('tcp://127.0.0.1:' + port);
      await endWorker(port);
      // The Worker's sockets keep their linger: the peer still receives.
      const received = new z.Received();
      let last = '';
      while (last !== 'last') {
        assert.equal(peer.recv(received), true);
        last = received.parts[0].size() === 4 ? received.parts[0].getString() : '';
        received.close();
      }
      peer.close();
      ctx.close();
    `, {
      body: `
        const socket = z.createPairSocket(ctx);
        socket.options.sendHwm = 32n << 20n;
        socket.connect('tcp://127.0.0.1:' + port);
        for (let sent = 0; sent < 256; sent += 1) {
          socket.send().message(Buffer.alloc(65_536)).submit_sync();
        }
        socket.send().message('last').submit_sync();
        kept.push(socket);`,
      shared,
      ending: 'terminate',
    });
  });
}

test('a process that ends right after its Worker ends normally', () => {
  for (let round = 0; round < 40; round += 1) {
    runChild(`
      await endWorker(await freePort());
      process.stdout.write('alive', () => process.exit());
      await new Promise(() => {});
    `, {
      body: openResources['an unanswered request'],
      shared: round % 2 === 1,
      ending: 'terminate',
    });
  }
});
