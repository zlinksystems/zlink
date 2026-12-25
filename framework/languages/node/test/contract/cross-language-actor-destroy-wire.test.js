'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { once } = require('node:events');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');
const { setTimeout: delay } = require('node:timers/promises');
const binding = require('@zlink-systems/zlink');

const foundation = '../../packages/framework/dist/runtime/foundation/';
const { encodeRouteMeshAdmission } = require(foundation + 'route-mesh-service-wire');
const { SERVICE_WIRE_REQUIRED_CAPABILITY } = require(foundation + 'service-wire-constants');
const { encodeServiceWireFields } = require(foundation + 'service-wire-protobuf');
const { encodeActorDestroyHeader, encodeStatefulReply } = require(
  foundation + 'service-stateful-wire-codec'
);
const { observeDestroySubmissions } = require('../../cross-language/actor-destroy-wire');

// The cross-language actor-destroy stage runs only on request. This file runs its two
// observers in the ordinary gate, so a record format they cannot read fails here.
const observerScript = path.resolve(
  __dirname,
  '../../../cpp/cross-language/actor_destroy_wire.cjs'
);
// The stage gives both endpoints one port on two loopback addresses; macOS configures only 127.0.0.1.
const relayTest = { skip: process.platform === 'darwin' };
const [DATA, REQUEST, REPLY, ERROR_REPLY] = [0, 1, 2, 3];
const CORRELATION = 5n;

const record = (head) => encodeServiceWireFields([head])[0];
const admission = (command) =>
  record(
    encodeRouteMeshAdmission(command, {
      meshName: 'mesh',
      nodeRoutingId: 'owner-rid',
      lifecycleGeneration: 1n,
      descriptorRevision: 1n,
      advertisedEndpoint: 'tcp://127.0.0.1:7001',
      channels: [],
      state: 'serving',
      securityIdentity: 'default',
      applicationVersion: 1n,
      protocolCapabilities: [SERVICE_WIRE_REQUIRED_CAPABILITY],
      objectRole: 'server',
      placementWeight: 100,
      activeCapacityLimit: 100,
      pendingCapacityLimit: 128,
      activeCapacityUsed: 0,
      pendingCapacityUsed: 0
    })
  );
const destroy = (correlation = CORRELATION) =>
  record(
    encodeActorDestroyHeader(correlation, {
      actor: { actorId: 'actor-id', generation: 7n, nodeRid: 'owner-rid' },
      targetNodeGeneration: 0xfedcba9876543210n,
      authorityOwnerGeneration: 9n,
      ownerLeaseGeneration: 11n
    })
  );
const reply = (correlation = CORRELATION) => record(encodeStatefulReply(correlation, 0, 0));

function frame(body, { kind = DATA, sequence = 1n, flags = 0 } = {}) {
  const header = Buffer.alloc(kind === DATA ? 8 : 16);
  header.set([0x5a, 1, flags, kind]);
  header.writeUInt32BE(body.length, 4);
  if (kind !== DATA) header.writeBigUInt64BE(sequence, 8);
  return Buffer.concat([header, body]);
}

async function until(condition, what, limit = Date.now() + 10_000) {
  while (!condition()) {
    assert.ok(Date.now() < limit, `timed out waiting for ${what}`);
    await delay(5);
  }
}

async function closeServer(server) {
  if (!server.listening) return;
  const closed = once(server, 'close');
  server.close();
  await closed;
}

function isObserverPortInUse(stderr, ports) {
  return Object.values(ports).some((port) =>
    new RegExp(`EADDRINUSE: address already in use 127\\.0\\.0\\.1:${port}(?!\\d)`).test(stderr)
  );
}

async function bindOnBothLoopbacks(onConnection, deadline) {
  for (;;) {
    assert.ok(
      Date.now() < deadline,
      'timed out selecting observer port on 127.0.0.1 and 127.0.0.2'
    );
    const server = net.createServer(onConnection);
    server.listen(0, '127.0.0.2');
    await once(server, 'listening');
    const { port } = server.address();
    const probe = net.createServer();
    try {
      probe.listen(port, '127.0.0.1');
      await once(probe, 'listening');
    } catch (error) {
      await closeServer(server);
      if (error?.code === 'EADDRINUSE') continue;
      throw error;
    }
    await closeServer(probe);
    return { server, port };
  }
}

async function startObserver(t, scenario, { beforeSpawn } = {}) {
  const deadline = Date.now() + 10_000;
  for (;;) {
    assert.ok(Date.now() < deadline, 'timed out starting observer');
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'actor-destroy-wire-'));
    const ports = {};
    const accepted = { owner: [], caller: [] };
    const servers = [];
    let observer;
    let closed;
    const cleanup = async () => {
      if (observer !== undefined) {
        if (observer.exitCode === null && observer.signalCode === null) {
          observer.kill();
        }
        await closed;
      }
      for (const socket of [...accepted.owner, ...accepted.caller]) socket.destroy();
      for (const server of servers) await closeServer(server);
      fs.rmSync(root, { recursive: true, force: true });
    };
    try {
      for (const role of ['owner', 'caller']) {
        const bound = await bindOnBothLoopbacks(
          (socket) => accepted[role].push(socket.on('error', () => {})),
          deadline
        );
        ports[role] = bound.port;
        servers.push(bound.server);
      }
      await beforeSpawn?.(ports);
      observer = spawn(
        process.execPath,
        [observerScript, root, 'run', scenario, String(ports.owner), String(ports.caller), root],
        { stdio: ['ignore', 'inherit', 'pipe'] }
      );
      closed = once(observer, 'close');
      closed.catch(() => {});
      let stderr = '';
      observer.stderr.setEncoding('utf8');
      observer.stderr.on('data', (chunk) => {
        stderr += chunk;
      });
      while (!fs.existsSync(path.join(root, 'run.wire.ready'))) {
        if (observer.exitCode !== null || observer.signalCode !== null) {
          const [code, signal] = await closed;
          if (isObserverPortInUse(stderr, ports)) {
            await cleanup();
            observer = undefined;
            closed = undefined;
            break;
          }
          if (stderr.length > 0) process.stderr.write(stderr);
          assert.fail(`observer exited (${signal ?? code})`);
        }
        assert.ok(Date.now() < deadline, 'timed out waiting for observer');
        await delay(5);
      }
      if (observer === undefined) continue;
      t.after(cleanup);
    } catch (error) {
      await cleanup();
      throw error;
    }

    return {
      allowAdmission: () => fs.writeFileSync(path.join(root, 'run.caller.admission'), ''),
      events(role) {
        const lines = fs.readFileSync(path.join(root, `run.${role}.wire`), 'utf8').split('\n');
        return lines.slice(0, -1).map((line) => {
          assert.ok(line.startsWith('actor-destroy|run=run|event='), line);
          const fields = line
            .split('|')
            .slice(2)
            .map((field) => field.split('='));
          return Object.fromEntries(fields.map(([key, value]) => [key, decodeURIComponent(value)]));
        });
      },
      // The caller dials the owner through the observer.
      async connect() {
        const count = accepted.owner.length;
        const caller = net.connect(ports.owner, '127.0.0.1').on('error', () => {});
        await until(() => accepted.owner.length > count, 'relayed connection');
        const ends = { caller, owner: accepted.owner[count] };
        const received = { caller: [], owner: [] };
        for (const role of ['caller', 'owner']) {
          ends[role].on('data', (chunk) => received[role].push(chunk));
        }
        return { ...ends, received: (role) => Buffer.concat(received[role]) };
      }
    };
  }
}

const named = (events, name) => events.filter(({ event }) => event === name);

test('the wire observer avoids a port taken on 127.0.0.1', relayTest, async (t) => {
  const listen = net.Server.prototype.listen;
  const blockers = [];
  let takenPort;
  let blockerListening;
  t.after(async () => {
    net.Server.prototype.listen = listen;
    for (const blocker of blockers) await closeServer(blocker);
  });
  net.Server.prototype.listen = function (...args) {
    if (takenPort === undefined && args[0] === 0 && args[1] === '127.0.0.2') {
      this.once('listening', () => {
        if (takenPort !== undefined) return;
        takenPort = this.address().port;
        const blocker = net.createServer();
        blockers.push(blocker);
        blockerListening = once(blocker, 'listening');
        listen.call(blocker, takenPort, '127.0.0.1');
      });
    }
    return listen.apply(this, args);
  };
  const observer = await startObserver(t, 'a', {
    beforeSpawn: async (ports) => {
      await blockerListening;
      assert.notEqual(ports.owner, takenPort);
      assert.notEqual(ports.caller, takenPort);
    }
  });
  assert.notEqual(takenPort, undefined);
  const link = await observer.connect();
  const sent = frame(destroy());
  link.caller.write(sent);
  await until(() => link.received('owner').length === sent.length, 'command 27');
  assert.deepEqual(link.received('owner'), sent);
});

test('the wire observer starts again on EADDRINUSE from 127.0.0.1', relayTest, async (t) => {
  const blockers = [];
  let occupiedPort;
  t.after(async () => {
    for (const blocker of blockers) await closeServer(blocker);
  });
  const observer = await startObserver(t, 'a', {
    beforeSpawn: async (ports) => {
      if (occupiedPort !== undefined) {
        assert.notEqual(ports.owner, occupiedPort);
        assert.notEqual(ports.caller, occupiedPort);
        return;
      }
      occupiedPort = ports.owner;
      const blocker = net.createServer();
      blockers.push(blocker);
      blocker.listen(occupiedPort, '127.0.0.1');
      await once(blocker, 'listening');
    }
  });
  assert.notEqual(occupiedPort, undefined);
  const link = await observer.connect();
  const sent = frame(destroy());
  link.caller.write(sent);
  await until(() => link.received('owner').length === sent.length, 'command 27');
  assert.deepEqual(link.received('owner'), sent);
});

test('the wire observer reads a split command 27 and its reply', relayTest, async (t) => {
  const observer = await startObserver(t, 'a');
  const link = await observer.connect();
  const sent = Buffer.concat([
    frame(Buffer.from('READY'), { flags: 0x02 }),
    frame(Buffer.alloc(0)),
    frame(destroy())
  ]);
  for (const byte of sent) {
    link.caller.write(Buffer.of(byte));
    await new Promise(setImmediate);
  }
  await until(() => link.received('owner').length === sent.length, 'command 27');
  assert.deepEqual(link.received('owner'), sent);
  const [{ timeUs, ...command }, ...more] = named(observer.events('caller'), 'command27Sent');
  assert.equal(more.length, 0);
  assert.ok(Math.abs(Number(timeUs) / 1000 - Date.now()) < 60_000);
  assert.deepEqual(command, {
    event: 'command27Sent',
    payloadBytes: '0',
    transportKind: '0',
    correlation: '5',
    actorId: 'actor-id',
    generation: '7',
    owner: 'owner-rid',
    nodeGeneration: String(0xfedcba9876543210n),
    ownerGeneration: '9',
    leaseGeneration: '11'
  });

  const answered = Buffer.concat([
    frame(Buffer.from([0, 0, 0, 1]), { kind: ERROR_REPLY }),
    frame(reply(6n)),
    frame(reply())
  ]);
  link.owner.write(answered);
  await until(() => link.received('caller').length === answered.length, 'reply');
  assert.equal(named(observer.events('caller'), 'command27Reply').length, 1);
  for (const role of ['owner', 'caller']) {
    assert.equal(named(observer.events(role), 'replyRecognized').length, 1);
    assert.equal(named(observer.events(role), 'error').length, 0);
  }
});

test('a reply on the other lane belongs to its own request', relayTest, async (t) => {
  const observer = await startObserver(t, 'a');
  const application = await observer.connect();
  const completion = await observer.connect();
  const sent = Buffer.concat([
    frame(destroy()),
    frame(admission(1), { kind: REQUEST, sequence: 9n })
  ]);
  application.caller.write(sent);
  await until(() => application.received('owner').length === sent.length, 'requests');
  const answered = frame(reply(), { kind: REPLY, sequence: 9n });
  completion.owner.write(answered);
  await until(() => completion.received('caller').length === answered.length, 'reply');
  assert.equal(named(observer.events('caller'), 'command27Reply').length, 0);
});

test('the wire observer holds the ADMIT of the owner until it is allowed', relayTest, async (t) => {
  const observer = await startObserver(t, 'admissionCheck');
  const first = await observer.connect();
  first.owner.write(frame(admission(2)));
  await until(() => named(observer.events('caller'), 'admissionHeld').length === 1, 'held ADMIT');
  first.caller.destroy();
  await until(
    () => named(observer.events('caller'), 'admissionDisconnected').length === 1,
    'disconnected route'
  );
  const second = await observer.connect();
  const admit = frame(admission(2));
  second.owner.write(admit);
  await until(() => named(observer.events('caller'), 'admissionHeld').length === 2, 'held ADMIT');
  second.caller.write(frame(admission(1)));
  await until(() => second.received('owner').length > 0, 'HELLO in the other direction');
  assert.equal(second.received('caller').length, 0);
  observer.allowAdmission();
  await until(() => second.received('caller').length === admit.length, 'allowed ADMIT');
  assert.deepEqual(second.received('caller'), admit);
  const events = observer.events('caller');
  assert.deepEqual(
    named(events, 'admissionHeld').map(({ connection, sender, action, reason }) => [
      connection,
      sender,
      action,
      reason
    ]),
    ['1', '2'].map((connection) => [connection, 'actor-destroy-owner', 'hold', 'admissionCheck'])
  );
  assert.equal(named(events, 'admissionAllowed').length, 1);
  assert.equal(named(events, 'error').length, 0);
});

for (const [name, frames] of [
  ['the format before protobuf', [frame(Buffer.from('ZM\x01\x1b\0\0\0\0\0\0\0\0\x05', 'latin1'))]],
  ['a record in two parts', [frame(destroy(), { flags: 1 }), frame(Buffer.from('payload'))]],
  ['a record without a command', [frame(record(Buffer.alloc(0)))]]
]) {
  test(`the wire observer reports ${name}`, relayTest, async (t) => {
    const observer = await startObserver(t, 'a');
    const link = await observer.connect();
    const closed = once(link.caller, 'close');
    link.caller.write(Buffer.concat(frames));
    await closed;
    await until(() => named(observer.events('caller'), 'error').length === 1, 'error event');
    assert.equal(named(observer.events('owner'), 'error').length, 1);
    assert.equal(link.received('owner').length, 0);
  });
}

for (const [scenario, errors] of [
  ['a', 1],
  ['d', 0]
]) {
  test(`a frame cut at the end is ${errors} error in scenario ${scenario}`, relayTest, async (t) => {
    const observer = await startObserver(t, scenario);
    const link = await observer.connect();
    const closed = once(link.owner, 'close');
    link.caller.end(Buffer.concat([frame(destroy()), frame(destroy()).subarray(0, 12)]));
    await closed;
    await until(() => named(observer.events('caller'), 'command27Sent').length === 1, 'command 27');
    if (errors > 0) {
      await until(() => named(observer.events('caller'), 'error').length === errors, 'error event');
    } else {
      await delay(100); // An error would be written just after the connection closed.
      assert.equal(named(observer.events('caller'), 'error').length, 0);
    }
  });
}

test('the submission observer counts command 27 and proves that it reads records', (t) => {
  const createRouterSocket = binding.createRouterSocket;
  t.after(() => {
    binding.createRouterSocket = createRouterSocket;
  });
  const submitted = [];
  binding.createRouterSocket = () => {
    const operation = () => ({
      parts: [],
      message(part) {
        this.parts.push(part);
        return this;
      },
      submit() {
        submitted.push(...this.parts);
        return 'submission';
      }
    });
    return { send: operation, request: operation };
  };
  const events = [];
  const restore = observeDestroySubmissions((event, fields) => events.push({ event, ...fields }));
  const router = binding.createRouterSocket();
  const records = [admission(1), destroy(), admission(2), Buffer.from('ZM\x01\x1b\0', 'latin1')];
  for (const part of records) {
    assert.equal(router.send().message(part).submit(), 'submission');
  }
  restore();
  assert.deepEqual(submitted, records);
  assert.deepEqual(events, [
    { event: 'submissionObserverReady' },
    { event: 'submissionRecognized', command: 1 },
    { event: 'command27Submitted' },
    {
      event: 'error',
      message: 'submission observer: Could not parse service wire ServiceRecord.'
    }
  ]);
});
