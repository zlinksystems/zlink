// SPDX-License-Identifier: MPL-2.0

import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import path from 'node:path';

const packagePath = path.resolve(__dirname, '../../dist');
const addonPath = path.resolve(__dirname, '../../build/Release/zlink.node');
const tlsCertDir = path.resolve(__dirname, '../../../../core/tests/certs/gen');

// What a Worker still has open when it ends. Each body runs in workerSource()
// and stores what must stay reachable in `kept`.
const openResources: Record<string, string> = {
  'a bound socket': `
    const socket = z.createRouterSocket(ctx);
    socket.bind('tcp://127.0.0.1:0');
    reportEndpoint(socket.options.lastEndpoint);
    kept.push(socket);`,
  'a readable handler': `
    const socket = z.createRouterSocket(ctx);
    socket.bind('tcp://127.0.0.1:0');
    reportEndpoint(socket.options.lastEndpoint);
    socket.setReadableHandler(() => {});
    kept.push(socket);`,
  'a readable handler closed just before the end': `
    const socket = z.createRouterSocket(ctx);
    socket.bind('tcp://127.0.0.1:0');
    reportEndpoint(socket.options.lastEndpoint);
    socket.setReadableHandler(() => {});
    beforeEnd = () => socket.close();`,
  'an unanswered request': `
    const router = z.createRouterSocket(ctx);
    const dealer = z.createDealerSocket(ctx);
    const poller = z.createPoller();
    router.bind(boundEndpoint);
    dealer.connect(boundEndpoint);
    poller.add(dealer, [z.PollEventFlag.PollCompletion], 1);
    dealer.setReadableHandler(() => {});
    kept.push(dealer.request().message('question').timeout(60_000).submit());
    const received = new z.Received();
    router.recv(received);
    kept.push(router, dealer, poller, received);`,
  'a backpressured send': `
    const native = require(workerData.addonPath);
    const receiver = z.createPairSocket(ctx);
    const sender = z.createPairSocket(ctx);
    const poller = z.createPoller();
    sender.options.immediate = true;
    sender.options.sendHwm = 512n;
    receiver.options.recvHwm = 512n;
    receiver.bind(boundEndpoint);
    sender.connect(boundEndpoint);
    poller.add(sender, [z.PollEventFlag.PollCompletion], 1);
    sender.setReadableHandler(() => {});
    let accepted = 0;
    let submission;
    for (; accepted < 4096; accepted += 1) {
      submission = native.socketSubmitSend(
        sender._native,
        Buffer.alloc(64),
        null,
        z.SendFlags.DontWait,
        1n,
      );
      if (submission.result !== z.SubmitResult.Ok)
        break;
    }
    assert.ok(accepted > 0);
    assert.equal(submission.result, z.SubmitResult.Backpressured);
    assert.notEqual(submission.completionId, 0n);
    kept.push(receiver, sender, poller, submission);`,
  'a poller with a socket, a timer and a monitor': `
    const socket = z.createPairSocket(ctx);
    const monitor = socket.monitorOpen();
    const timer = z.createTimer();
    const poller = z.createPoller();
    const events = z.createPollEvents(3);
    socket.bind('tcp://127.0.0.1:0');
    reportEndpoint(socket.options.lastEndpoint);
    poller.add(socket, [z.PollEventFlag.PollIn], 1);
    poller.add(monitor, [z.PollEventFlag.PollIn], 2);
    poller.add(timer, 3);
    timer.start(1_000_000n, 0n);
    poller.wait(events, 5_000);
    kept.push(socket, monitor, timer, poller, events);`,
};

const inprocResources = new Set(['an unanswered request', 'a backpressured send']);

const workerSource = (body: string): string => `
  const { parentPort, workerData } = require('node:worker_threads');
  const assert = require('node:assert/strict');
  const z = require(workerData.packagePath);
  const { endpoint: initialEndpoint, shared, ending } = workerData;
  const ctx = shared ? z.sharedContext() : z.createContext();
  const kept = globalThis.kept = [];
  let boundEndpoint = initialEndpoint || '';
  let beforeEnd = () => {};
  const reportEndpoint = (endpoint) => {
    boundEndpoint = endpoint;
    parentPort.postMessage({ endpoint });
  };
  ${body}
  setTimeout(() => {
    beforeEnd();
    if (ending === 'process.exit') {
      process.exit(0);
    }
    parentPort.on('message', () => {});
    parentPort.postMessage({ ready: true, endpoint: boundEndpoint });
  }, 1);
`;

interface WorkerEnd {
  readonly body: string;
  readonly shared: boolean;
  readonly ending: string;
}

function runChild(script: string, { body, shared, ending }: WorkerEnd): void {
  const child = spawnSync(process.execPath, ['-e', `
    const { Worker } = require('node:worker_threads');
    const { once } = require('node:events');
    const assert = require('node:assert/strict');
    const data = ${JSON.stringify({ packagePath, addonPath, tlsCertDir, shared, ending })};
    const workerSource = ${JSON.stringify(workerSource(body))};
    async function endWorker(endpoint) {
      const worker = new Worker(workerSource, {
        eval: true,
        workerData: { ...data, endpoint },
      });
      let reportedEndpoint = endpoint || null;
      let ready = false;
      let workerError = null;
      worker.on('error', (err) => { workerError = err; });
      worker.on('message', (msg) => {
        if (msg && typeof msg.endpoint === 'string') reportedEndpoint = msg.endpoint;
        if (msg && msg.ready === true) ready = true;
      });
      const exited = once(worker, 'exit');
      if (data.ending === 'terminate') {
        await new Promise((resolve, reject) => {
          const onMessage = (msg) => {
            if (msg && msg.ready === true) {
              worker.off('exit', onExit);
              resolve();
            }
          };
          const onExit = (code) => {
            worker.off('message', onMessage);
            reject(workerError || new Error('worker exited before ready with code ' + code));
          };
          worker.on('message', onMessage);
          worker.once('exit', onExit);
        });
        await worker.terminate();
      }
      const [exitCode] = await exited;
      assert.equal(workerError, null, workerError?.stack || workerError?.message);
      if (data.ending === 'process.exit') {
        assert.equal(exitCode, 0, 'expected process.exit(0), got ' + exitCode);
      } else {
        assert.equal(ready, true, 'expected ready message before terminate');
        assert.equal(exitCode, 1, 'expected terminate exit code 1, got ' + exitCode);
      }
      return reportedEndpoint;
    }
    (async () => { ${script} })().then(() => process.stdout.write('alive'));
  `], { encoding: 'utf8', timeout: 20_000 });
  assert.equal(child.error, undefined, child.error?.message);
  assert.equal(child.signal, null, `the process died with ${child.signal}`);
  assert.equal(child.status, 0, child.stderr);
  assert.equal(child.stdout, 'alive', child.stderr);
}

for (const [name, body] of Object.entries(openResources)) {
  const isInproc = inprocResources.has(name);
  for (const shared of [false, true]) {
    for (const ending of ['terminate', 'process.exit']) {
      test(`a Worker ended by ${ending} releases ${name} (shared context: ${shared})`, () => {
        runChild(`
          const z = require(data.packagePath);
          const isInproc = ${JSON.stringify(isInproc)};
          const sharedCtx = isInproc && data.shared ? z.sharedContext() : null;
          const fixedInproc = isInproc
            ? 'inproc://worker-exit-${name === 'an unanswered request' ? 'request' : 'send'}-' + process.pid
            : null;
          for (let round = 0; round < 5; round += 1) {
            const endpoint = await endWorker(fixedInproc);
            assert.equal(typeof endpoint, 'string');
            if (isInproc) {
              assert.equal(endpoint, fixedInproc);
            } else {
              assert.ok(endpoint.startsWith('tcp://127.0.0.1:'));
            }
            // The endpoint is free again and new sockets exchange messages.
            const ctx = sharedCtx || z.createContext();
            const server = z.createPairSocket(ctx);
            const client = z.createPairSocket(ctx);
            const received = new z.Received();
            server.bind(endpoint);
            client.connect(endpoint);
            client.send().message('after').submit_sync();
            server.recv(received);
            assert.equal(received.parts[0].getString(), 'after');
            received.close();
            client.close();
            server.close();
            if (!sharedCtx) ctx.close();
          }
        `, { body, shared, ending });
      });
    }
  }
}

test('a package that only an ended Worker loaded keeps the process alive', () => {
  runChild(`
    const endpoint = await endWorker();
    assert.equal(typeof endpoint, 'string');
    assert.ok(endpoint.startsWith('tcp://127.0.0.1:'));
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
      const ctx = z.createContext();
      const peer = z.createPairSocket(ctx);
      peer.options.recvHwm = 65_536n;
      peer.bind('tcp://127.0.0.1:0');
      const endpoint = peer.options.lastEndpoint;
      await endWorker(endpoint);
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
        socket.connect(boundEndpoint);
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
  const tlsBody = `
    const path = require('node:path');
    const router = z.createRouterSocket(ctx);
    const dealer = z.createDealerSocket(ctx);
    const poller = z.createPoller();
    router.setTlsServer(
      path.join(workerData.tlsCertDir, 'server.crt'),
      path.join(workerData.tlsCertDir, 'server.key'),
      false,
    );
    dealer.setTlsClient(
      path.join(workerData.tlsCertDir, 'ca.crt'),
      'localhost',
      false,
    );
    router.bind('tls://127.0.0.1:0');
    dealer.connect(router.options.lastEndpoint);
    dealer.send().message('ready').submit_sync();
    const hello = new z.Received();
    assert.equal(router.recv(hello), true);
    hello.close();
    poller.add(dealer, [z.PollEventFlag.PollCompletion], 1);
    dealer.setReadableHandler(() => {});
    kept.push(dealer.request().message('question').timeout(60_000).submit());
    const received = new z.Received();
    assert.equal(router.recv(received), true);
    kept.push(router, dealer, poller, received);`;
  for (let round = 0; round < 40; round += 1) {
    runChild(`
      await endWorker('inproc://worker-exit-request-' + process.pid + '-' + ${round});
      process.stdout.write('alive', () => process.exit());
      await new Promise(() => {});
    `, {
      body: openResources['an unanswered request'],
      shared: round % 2 === 1,
      ending: 'terminate',
    });
  }
  for (let round = 0; round < 20; round += 1) {
    runChild(`
      await endWorker();
      process.stdout.write('alive', () => process.exit());
      await new Promise(() => {});
    `, {
      body: tlsBody,
      shared: round % 2 === 1,
      ending: 'terminate',
    });
  }
});
