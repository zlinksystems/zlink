'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { randomUUID } = require('node:crypto');
const { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const path = require('node:path');
const test = require('node:test');
const { setTimeout: wait } = require('node:timers/promises');
const { Injectable, Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const nest = require('../packages/nestjs/dist');
const connector = require('../packages/stream-connector/dist');
const { ZLinkRedisLocationStore } = require('../packages/framework-locations-redis/dist');
const { decodeActorCompletion } = require('../packages/framework/dist/runtime/actors/actor-client');
const { encodeActorReply } = require('../packages/framework/dist/runtime/actors/actor-reply');
const { ZLinkBufferMessage } = require('../packages/framework/dist/runtime/backend/runtime-message');
const { OperationKind } = require('../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  decodeMultipartParts
} = require('../packages/framework/dist/runtime/foundation/service-wire-m6a-codec');
const protocol = require('../packages/framework/dist/runtime/streams/protocol');

const redis = process.env.ZLINK_REDIS_TEST_ENDPOINT;
// Off: the .NET host uses the public API only, with LZ4 configured.
// On: the .NET host also sets the internal option that compresses an Actor reply.
const forced = process.env.ZLINK_CROSS_FORCE_ACTOR_REPLY_COMPRESSION === '1';
const actorId = 'reply-actor';
const packetName = 'CrossLangProbeReq';
const marker = 'a'.repeat(256);
const testHost = path.join(
  __dirname,
  '../../dotnet/cross-language/Zlink.Framework.TestHost/Zlink.Framework.TestHost.csproj'
);

async function until(read, description) {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    if (await read()) return;
    await wait(20);
  }
  assert.fail(description);
}

/** The .NET host that owns the Actor. */
async function startOwner(t, closing, mesh, prefix) {
  const directory = mkdtempSync(path.join(tmpdir(), 'zlink-actor-reply-'));
  const stopFile = path.join(directory, 'stop');
  const eventFile = path.join(directory, 'events');
  const child = spawn(
    'dotnet',
    // prettier-ignore
    ['run', '--no-build', '--project', testHost, '--framework', 'net8.0', '--',
      'actor-reply-owner', '--mesh-name', mesh, '--bind-endpoint', 'tcp://127.0.0.1:0',
      '--redis-endpoint', redis, '--redis-key-prefix', prefix, '--actor-id', actorId,
      '--stop-file', stopFile, '--event-file', eventFile],
    { stdio: ['ignore', 'pipe', 'pipe'] }
  );
  let output = '';
  for (const stream of [child.stdout, child.stderr])
    stream.setEncoding('utf8').on('data', (text) => (output += text));
  const exited = new Promise((resolve) => child.once('close', resolve));
  closing.push(async () => {
    writeFileSync(stopFile, 'STOP');
    const force = setTimeout(() => child.kill('SIGKILL'), 15_000);
    await exited;
    clearTimeout(force);
    if (!t.passed) {
      console.log(output);
      if (existsSync(eventFile)) console.log(readFileSync(eventFile, 'utf8'));
    }
    rmSync(directory, { recursive: true, force: true });
  });
  await until(() => {
    assert.equal(child.exitCode, null, output);
    return output.includes('READY:');
  }, 'the .NET host is not ready');
}

/** The Node host that calls the Actor and holds the Session of a STREAM client. */
async function startGateway(closing, mesh, prefix) {
  let app;
  class SessionFactory {
    create(context) {
      return {
        context,
        async onDispatch(dispatch, payload) {
          if (dispatch.packetName === 'Bind') {
            await context.actors.bind(await app.get(nest.ZLINK_ACTOR_MANAGER).find(actorId));
            await context.client.reply({ bound: true }).submit();
          } else if (dispatch.packetName === 'Compressed') {
            await context.client.reply({ marker }).compress().submit();
          } else {
            await dispatch.actor.relay(payload);
          }
        }
      };
    }
  }
  class Entry {
    onCreateActor() {
      return { accepted: true };
    }
  }
  const providers = [SessionFactory, Entry];
  for (const type of providers) Injectable()(type);
  const builder = nest.zlinkFramework().addLocationStore(
    new ZLinkRedisLocationStore({ url: `redis://${redis}`, keyPrefix: `${prefix}:location` })
  );
  const route = builder.addRouteMesh(mesh).listen('tcp://127.0.0.1:0');
  route.channel(mesh).server();
  route.objects().server().addEntrySpot(Entry, 'gateway-player');
  builder
    .addStreamNode('clients')
    .bind('ws://127.0.0.1:0')
    .enableActorDispatch()
    .registerSession(SessionFactory);
  class App {}
  Module({ imports: [nest.ZLinkModule.forRoot(builder.build())], providers })(App);
  app = await NestFactory.createApplicationContext(App, { logger: false, abortOnError: false });
  closing.push(() => app.close());
  await until(
    () => app.get(nest.ZLINK_ROUTE_MESH_RUNTIME).snapshot(mesh).readyPeerCount > 0,
    'the hosts did not admit each other'
  );
  return app;
}

/** Keeps every Actor request of the gateway and the frames of the replies as they arrived. */
function observeActorRequests(node) {
  const requests = [];
  const replies = [];
  const { requestToActor, deliverCompletion } = node;
  node.requestToActor = function observedRequest(actor, parts, options, completion) {
    requests.push({
      parts: parts.map((part) => Buffer.from(part instanceof Uint8Array ? part : part.data())),
      routeFence: options.routeFence
    });
    return requestToActor.call(this, actor, parts, options, completion);
  };
  node.deliverCompletion = function observedReply(id, kind, result, completion) {
    if (kind === OperationKind.ActorRequest && result.payload !== undefined)
      replies.push(...decodeMultipartParts(result.payload.payload, (part) => Buffer.from(part)));
    return deliverCompletion.call(this, id, kind, result, completion);
  };
  return { requests, replies };
}

/** What the header says about the payload, and what a receiver that follows it reads. */
function describe(header, payload) {
  const { flags } = protocol.decodeStreamHeader(header);
  const compressed = (flags & protocol.ZLinkStreamHeaderFlags.PayloadCompressed) !== 0;
  const head = Buffer.from(payload).subarray(0, 12).toString('hex');
  try {
    const json = compressed ? protocol.lz4Unpickle(payload, 4096) : payload;
    const read = JSON.parse(Buffer.from(json).toString('utf8'));
    return { compressed, size: payload.length, head, marker: read.marker };
  } catch (error) {
    return { compressed, size: payload.length, head, error: error.message };
  }
}

function describeFrame(bytes) {
  const { header, payload } = protocol.decodeStreamFrame(bytes);
  return describe(header, payload);
}

test(
  'a .NET Actor reply is read correctly after Node received it',
  { timeout: 150_000, skip: redis === undefined && 'ZLINK_REDIS_TEST_ENDPOINT is not set' },
  async (t) => {
    const mesh = `actor-reply-${randomUUID()}`;
    const closing = [];
    t.after(async () => {
      for (const close of closing.reverse()) await close();
    });
    await startOwner(t, closing, mesh, mesh);
    const app = await startGateway(closing, mesh, mesh);
    const runtime = app.get(nest.ZLINK_FRAMEWORK_RUNTIME, { strict: false });
    const { requests, replies } = observeActorRequests(runtime.spotNodeRuntime.meshNode(mesh));
    const client = connector.zlinkStreamConnectorFactory.create({
      endpoint: runtime.getListenerStatus('stream', 'clients').endpoint,
      dispatchMode: connector.ZlinkStreamDispatchMode.Immediate
    });
    closing.push(() => client.close());
    await client.connect();
    const actors = app.get(nest.ZLINK_ACTOR_CLIENT);
    await until(
      () => app.get(nest.ZLINK_ACTOR_MANAGER).find(actorId),
      'the gateway did not find the Actor'
    );
    await client.request({}).packetName('Bind').submit();
    const session = client.actor(actorId);

    async function check(name, actorReplies, call) {
      await t.test(name, { timeout: 20_000 }, async () => {
        requests.length = 0;
        replies.length = 0;
        let outcome;
        try {
          outcome = { marker: (await call()).marker };
        } catch (error) {
          outcome = { error: `${error.name}: ${error.message}` };
        }
        const sent = requests.map(({ parts }) => describe(...parts));
        const wire = replies.map(describeFrame);
        console.log(`observed ${JSON.stringify({ name, forced, sent, wire, outcome })}`);
        for (const request of sent)
          assert.equal(request.marker, marker, 'request that Node sent to the .NET host');
        assert.equal(wire.length, actorReplies, 'Actor replies from the .NET host');
        for (const frame of wire) {
          assert.equal(frame.compressed, forced, 'compressed flag of the .NET reply');
          assert.equal(frame.marker, marker, 'content of the .NET reply');
        }
        assert.deepEqual(outcome, { marker });
      });
    }

    await check('Node Actor client', 1, () =>
      actors.requestToActor(actorId, { marker }).packetName(packetName).submit()
    );
    await check('STREAM client of a Node Session', 1, () =>
      session.request({ marker }).packetName(packetName).submit()
    );
    await check('STREAM client of a Node Session, compressed request', 1, () =>
      session.request({ marker }).packetName(packetName).compress().submit()
    );
    // The former host of a moved Actor sends the request on and answers the caller itself.
    await actors
      .requestToActor(actorId, { marker })
      .packetName(packetName)
      .submit()
      .catch(() => undefined);
    const { parts, routeFence } = requests.at(-1);
    await check('caller of a former Node host', 1, async () => {
      const reply = await runtime.boundSessionRelay.actorPackets.relayMessageFollow(
        {
          actorId,
          objectGeneration: routeFence.actor.generation,
          nodeRid: routeFence.actor.nodeRid,
          meshName: mesh
        },
        routeFence,
        parts,
        { kind: 'actorRequest', operation: { high: 1n, low: 1n }, hopCount: 1 }
      );
      const frames = encodeActorReply(
        parts[0],
        protocol.ZLinkStreamMessageKind.Response,
        reply,
        undefined,
        false
      );
      return decodeActorCompletion({
        terminalResult: 0,
        failureCode: 0,
        parts: frames.map((frame) => ZLinkBufferMessage.from(frame))
      });
    });
    await check('Node Session reply with compress()', 0, () =>
      client.request({}).packetName('Compressed').submit()
    );
  }
);
