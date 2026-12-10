const assert = require('node:assert/strict');
const test = require('node:test');
const connector = require('../../packages/stream-connector/dist');
const wire = require('../../packages/stream-wire/dist');
const protocolCodecs = require('./helpers/stream-protocol-codecs');
const { ZLINK_STREAM_MAX_UNRELIABLE_BODY } = require('../../packages/stream-connector/dist/Runtime/ZlinkStreamFrameSender');

// Node stream connector (WebSocket, no Core): spec stream-connector 32 §4.2, §4.7, §5.1, §5.6.
// It keeps Core's latest-per-channel queue and 890-byte check itself and sends kind 6.

const Raw = connector.ZlinkStreamCodec.Raw;

class Connection {
  constructor() {
    this.frames = [];
    this.inbound = [];
    this.gates = [];
  }
  write(frame) {
    this.frames.push(frame);
    const gate = this.gates.shift();
    return gate === undefined ? Promise.resolve() : gate.promise;
  }
  async read() { return this.inbound.shift(); }
  async close() {}
  push(header, payload = new Uint8Array()) {
    this.inbound.push(protocolCodecs.ZlinkStreamFrameCodec.encode(
      protocolCodecs.ZlinkStreamHeaderCodec.encode(header), payload
    ));
  }
}

function gate() {
  let release;
  const promise = new Promise((resolve) => { release = resolve; });
  return { promise, release };
}

async function connect() {
  const connection = new Connection();
  const instance = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://unreliable.test/stream',
    transportFactory: { async connect() { return connection; } },
    heartbeat: { enabled: false },
    reconnect: { enabled: false }
  });
  await instance.connect();
  return { instance, connection };
}

function decode(frame) {
  const decoded = wire.decodeStreamWireFrame(frame);
  return { header: wire.decodeStreamWireHeader(decoded.header), payload: decoded.payload };
}

const payload = (length) => ({ codec: Raw, payload: new Uint8Array(length).fill(7) });
const control = (name, bytes) => ({
  kind: connector.ZlinkStreamMessageKind.Control, codec: Raw, flags: 0, name,
  metadata: connector.ZlinkStreamMetadataMap.empty, bytes
});
const feed = (connection, name, bytes) => connection.push(control(name), Uint8Array.from(bytes));
const kindSix = (extra) => ({
  kind: connector.ZlinkStreamMessageKind.Unreliable, codec: Raw, flags: 0, name: 'Move',
  metadata: connector.ZlinkStreamMetadataMap.empty, channel: 3, bindingGeneration: 0, ...extra
});

test('connector sends a kind 6 frame with the chosen channel and no compression', async () => {
  const { instance, connection } = await connect();
  try {
    await instance.send(payload(4)).packetName('Move').unreliable(9).submit();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(connection.frames.length, 1);
    const { header, payload: body } = decode(connection.frames[0]);
    assert.equal(header.kind, wire.ZlinkStreamMessageKind.Unreliable);
    assert.equal(header.channel, 9);
    assert.equal(header.bindingGeneration, 0);
    assert.equal(header.name, 'Move');
    assert.equal(body.length, 4);
    assert.throws(() => instance.send(payload(1)).packetName('Move').unreliable(256), (e) => e.error.code === 'validationFailed');
    await assert.rejects(
      instance.send(payload(1)).packetName('Move').compress().unreliable(1).submit(),
      (e) => e.error.code === 'validationFailed'
    );
  } finally {
    await instance.close();
  }
});

test('only the latest message per channel waits in the queue, channels take turns', async () => {
  const { instance, connection } = await connect();
  try {
    const first = gate();
    connection.gates.push(first);
    const reliable = instance.send(payload(1)).packetName('Reliable').submit();
    // The first frame is being written; everything below queues behind it.
    const send = (name, channel, length) => instance.send(payload(length)).packetName(name).unreliable(channel).submit();
    await send('Old', 1, 1);
    await send('New', 1, 2);
    await send('Other', 2, 3);
    first.release();
    await reliable;
    await new Promise((resolve) => setTimeout(resolve, 20));
    const names = connection.frames.map((frame) => decode(frame).header.name);
    assert.deepEqual(names, ['Reliable', 'New', 'Other']);
  } finally {
    await instance.close();
  }
});

test('890 bytes of header plus payload is the bound; one more fails before any write', async () => {
  const { instance, connection } = await connect();
  try {
    await instance.send(payload(0)).packetName('Move').unreliable(0).submit();
    await new Promise((resolve) => setImmediate(resolve));
    const headerAndPrefix = connection.frames[0].length;
    const headerOnly = headerAndPrefix - 6;
    const room = ZLINK_STREAM_MAX_UNRELIABLE_BODY - headerOnly;
    await instance.send(payload(room)).packetName('Move').unreliable(1).submit();
    await assert.rejects(
      instance.send(payload(room + 1)).packetName('Move').unreliable(2).submit(),
      (error) => error.error.code === 'validationFailed'
    );
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(connection.frames.length, 2);
  } finally {
    await instance.close();
  }
});

test('the connector 890 constant equals Core ZLINK_STREAM_OPT_UDP_MAX_UNRELIABLE_BODY', () => {
  // Core derives the bound as one inline payload minus the unreliable prefix on every route
  // (core/src/runtime/sockets/stream/unreliable_channel_queue.hpp); the binding cannot read it.
  const path = require('node:path');
  const { readSourceText } = require('./helpers/source-text');
  const queue = readSourceText(path.join(
    __dirname, '../../../../../core/src/runtime/sockets/stream/unreliable_channel_queue.hpp'
  ));
  const number = (name) => Number(new RegExp(`${name}\\s*=\\s*(\\d+);`).exec(queue)[1]);
  assert.match(queue, /MaxUnreliableBodyBytes = InlinePayloadBytes - ChannelLayer::PrefixBytes;/);
  assert.equal(ZLINK_STREAM_MAX_UNRELIABLE_BODY, number('InlinePayloadBytes') - number('PrefixBytes'));
  assert.equal(ZLINK_STREAM_MAX_UNRELIABLE_BODY, 890);
});

test('kind 6 from the server reaches the Send handler with its channel; Actor slots need the current generation', async () => {
  const { instance, connection } = await connect();
  const received = [];
  instance.on('Move', (message) => received.push([message.actorId, message.unreliableChannel]));
  try {
    connection.push(kindSix({ channel: 5 }), new Uint8Array());
    await instance.dispatch();
    assert.deepEqual(received, [[undefined, 5]]);

    feed(connection, '$zlink.actor.bound', wire.encodeStreamWireActorBoundPayload(1, 'A'));
    const slotted = (bindingGeneration) => connection.push(kindSix({
      flags: wire.ZlinkStreamHeaderFlags.HasActorSlot, actorSlot: 1, bindingGeneration
    }));
    // Between bound and generation: no generation yet, dropped.
    slotted(1);
    await instance.dispatch();
    assert.equal(received.length, 1);

    feed(connection, '$zlink.actor.generation', wire.encodeStreamWireActorGenerationPayload(1, 3));
    slotted(2); // not the current generation
    slotted(3);
    await instance.dispatch();
    assert.deepEqual(received.slice(1), [['A', 3]]);

    connection.push(kindSix({ flags: wire.ZlinkStreamHeaderFlags.HasActorSlot, actorSlot: 2, bindingGeneration: 1 }));
    await instance.dispatch();
    assert.equal(received.length, 2); // unknown slot dropped, connection stays
    assert.equal(instance.state, connector.ZlinkStreamConnectionState.Connected);
  } finally {
    await instance.close();
  }
});

test('Actor unreliable send uses only the announced generation', async () => {
  const { instance, connection } = await connect();
  try {
    feed(connection, '$zlink.actor.bound', wire.encodeStreamWireActorBoundPayload(1, 'A'));
    await instance.dispatch();
    const actor = instance.actor('A');
    await assert.rejects(
      actor.send(payload(1)).packetName('Move').unreliable(1).submit(),
      (e) => e.error.code === 'validationFailed'
    );
    feed(connection, '$zlink.actor.generation', wire.encodeStreamWireActorGenerationPayload(1, 4));
    await instance.dispatch();
    await actor.send(payload(1)).packetName('Move').unreliable(1).submit();
    await new Promise((resolve) => setImmediate(resolve));
    const { header } = decode(connection.frames.at(-1));
    assert.equal(header.kind, wire.ZlinkStreamMessageKind.Unreliable);
    assert.equal(header.actorSlot, 1);
    assert.equal(header.bindingGeneration, 4);
  } finally {
    await instance.close();
  }
});

test('an invalid actor generation control ends the connection like other bad controls', async () => {
  const { instance, connection } = await connect();
  try {
    feed(connection, '$zlink.actor.generation', wire.encodeStreamWireActorGenerationPayload(1, 1));
    await instance.dispatch();
    assert.notEqual(instance.state, connector.ZlinkStreamConnectionState.Connected);
  } finally {
    await instance.close();
  }
});
