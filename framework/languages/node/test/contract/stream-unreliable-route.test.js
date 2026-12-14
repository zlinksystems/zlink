const assert = require('node:assert/strict');
const test = require('node:test');
const wire = require('../../packages/stream-wire/dist');
const { ZLinkStreamBindingRuntime } = require('../../packages/framework/dist/internal');
const { SubmitResult, ZLinkBackendResultError } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const { ZLinkManagedStream } = require('../../packages/framework/dist/runtime/streams/managed-stream');
const { ZLinkSubmitStatus } = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  ZLinkStreamMessageKind, ZLinkStreamCodec, encodeStreamFrame, decodeStreamFrame, decodeStreamHeader
} = require('../../packages/framework/dist/runtime/streams/protocol');
const { ZLinkBoundSessionService } = require('../../packages/framework/dist/runtime/streams/bound-session-service');
const { ZLinkStreamFrameMessageFactory } = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');

// Spec stream-connector 32 §5.1: the path of an unreliable send is chosen from the connection's
// transport, which Core reports in ConnectionReady. UDP keeps Send plus the Core prefix; every
// byte-stream transport sends kind 6; INPROC fails; there is no reliable fallback.

function sendHeader() {
  return {
    kind: ZLinkStreamMessageKind.Send, codec: ZLinkStreamCodec.Json, flags: 0,
    name: 'Snapshot', metadata: new Map()
  };
}

function recordingSocket(accept = true) {
  const unreliable = [];
  const reliable = [];
  return {
    unreliable,
    reliable,
    sendUnreliable(rid, channel, generation, headerLength, body) {
      unreliable.push({ rid, channel, generation, headerLength, body: Buffer.from(body) });
      if (!accept) throw new ZLinkBackendResultError('submit', SubmitResult.NotSupported);
    },
    async submit(_rid, message) { reliable.push(message.data()); }
  };
}

function connected(socket, localAddr) {
  const stream = new ZLinkManagedStream(socket, 'session');
  stream.updateAddresses(localAddr, 'peer');
  return stream;
}

test('route comes from the local endpoint scheme Core reports, once per connection', () => {
  const route = (address) => {
    const stream = new ZLinkManagedStream(recordingSocket(), 'session');
    stream.updateAddresses(address, 'peer');
    return stream.route;
  };
  const datagram = route('udp://127.0.0.1:1');
  assert.equal(route('quic://127.0.0.1:1'), datagram);
  const byteStream = route('tcp://127.0.0.1:1');
  assert.notEqual(byteStream, datagram);
  for (const address of ['tls://h:1', 'ws://h:1', 'wss://h:1', 'ipc:///tmp/x', 'inproc://x']) {
    assert.equal(route(address), byteStream, address);
  }
  const stream = connected(recordingSocket(), 'tcp://127.0.0.1:1');
  stream.updateAddresses('tcp://127.0.0.1:2', 'peer');
  assert.throws(() => stream.updateAddresses('udp://127.0.0.1:1', 'peer'), /different transport/);
  for (const address of [undefined, '', 'local', 'carrier-pigeon://x', '://x']) {
    assert.throws(
      () => new ZLinkManagedStream(recordingSocket(), 'session').updateAddresses(address, 'peer'),
      /names no known transport/,
      String(address)
    );
  }
});

test('a session unreliable send before ConnectionReady reports Unavailable or ShuttingDown', async () => {
  const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
  for (const forced of [false, true]) {
    const socket = recordingSocket();
    const stream = new ZLinkManagedStream(socket, 'session');
    const runtime = new ZLinkStreamBindingRuntime({ flowCreationEnabled: () => false });
    const session = runtime.createSessionContext(stream);
    if (forced) stream.shutdownSignal = AbortSignal.abort();
    await assert.rejects(
      () => session.client.send({}).packetName('Snapshot').unreliable(1).submit(),
      { kind: forced ? ZLinkFrameworkErrorKind.ShuttingDown : ZLinkFrameworkErrorKind.Unavailable }
    );
    assert.equal(socket.unreliable.length, 0);
    assert.equal(socket.reliable.length, 0);
  }
});

test('TCP session unreliable send reaches Core as a kind 6 header with the chosen channel', async () => {
  const socket = recordingSocket();
  const stream = connected(socket, 'tcp://127.0.0.1:1');
  const headerInput = sendHeader();
  Object.defineProperty(headerInput, 'extraField', {
    enumerable: true,
    get() { assert.fail('encoding copied a field outside the STREAM header'); }
  });
  const frame = { header: headerInput, payload: Buffer.from('{"a":1}') };
  assert.equal((await stream.submitUnreliableFrame(frame, 9)).status, ZLinkSubmitStatus.Submitted);
  assert.equal(socket.unreliable.length, 1);
  const [sent] = socket.unreliable;
  assert.equal(sent.channel, 9);
  assert.equal(sent.generation, 0);
  const header = decodeStreamHeader(sent.body.subarray(0, sent.headerLength));
  assert.equal(header.kind, ZLinkStreamMessageKind.Unreliable);
  assert.equal(header.channel, 9);
  assert.equal(header.bindingGeneration, 0);
  assert.equal(header.name, 'Snapshot');
  assert.deepEqual(sent.body.subarray(sent.headerLength), Buffer.from('{"a":1}'));
  assert.equal(socket.reliable.length, 0);
});

test('TCP Session.send encodes the kind 6 golden frame directly', async (t) => {
  const socket = recordingSocket();
  const stream = connected(socket, 'tcp://127.0.0.1:1');
  const runtime = new ZLinkStreamBindingRuntime({ flowCreationEnabled: () => false });
  const session = runtime.createSessionContext(stream);
  const golden = Buffer.from('f206010009000008536e617073686f747b2261223a317d', 'hex');
  const encode = t.mock.method(wire, 'encodeStreamWireHeader');

  await session.client.send({ a: 1 }).packetName('Snapshot').unreliable(9).submit();
  assert.deepEqual(socket.unreliable.map(({ headerLength, body }) => [headerLength, body]), [[16, golden]]);
  assert.deepEqual(encode.mock.calls.map(({ arguments: [header] }) => header.kind), [
    ZLinkStreamMessageKind.Unreliable
  ]);
});

test('UDP session unreliable send keeps the Send header for the Core prefix', async () => {
  const socket = recordingSocket();
  const stream = connected(socket, 'udp://127.0.0.1:1');
  const frame = { header: sendHeader(), payload: Buffer.from('{}') };
  const bytes = encodeStreamFrame(frame.header, frame.payload);
  await stream.submitUnreliableFrame(frame, 2);
  const { header } = decodeStreamFrame(bytes);
  assert.deepEqual(socket.unreliable.map((sent) => [sent.channel, sent.generation, sent.headerLength]), [
    [2, 0, header.length]
  ]);
  assert.deepEqual(socket.unreliable[0].body, Buffer.from(bytes.subarray(6)));
});

test('the unreliable path rejects non-Send headers', async () => {
  for (const address of ['tcp://h:1', 'udp://h:1']) {
    const socket = recordingSocket();
    const stream = connected(socket, address);
    const request = { header: { ...sendHeader(), kind: ZLinkStreamMessageKind.Request, requestSeq: 1n }, payload: Buffer.from('{}') };
    await assert.rejects(() => stream.submitUnreliableFrame(request, 0), /must be a Send/);
    assert.equal(socket.unreliable.length, 0);
    assert.deepEqual(socket.reliable, []);
  }
});

test('bound Actor unreliable send carries the slot generation read in the Session turn', async () => {
  const slot = { actorSlot: 0x1234, context: { udpBindingGenerationForSlot: () => 0x5678 } };
  for (const [address, kind, headerGeneration] of [
    ['tcp://h:1', ZLinkStreamMessageKind.Unreliable, 0x5678],
    ['udp://h:1', ZLinkStreamMessageKind.Send, undefined]
  ]) {
    const socket = recordingSocket();
    const stream = connected(socket, address);
    const frame = { header: sendHeader(), payload: Buffer.from('{}') };
    const submit = stream.captureBoundActorSubmission('actor', (payload) =>
      stream.submitUnreliableFrame(payload, 3, slot)
    );
    assert.equal((await submit(frame)).status, ZLinkSubmitStatus.Submitted);
    const [sent] = socket.unreliable;
    assert.deepEqual([sent.channel, sent.generation], [3, 0x5678]);
    const header = decodeStreamHeader(sent.body.subarray(0, sent.headerLength));
    assert.equal(header.kind, kind);
    assert.equal(header.bindingGeneration, headerGeneration);
    assert.equal(header.actorSlot, 0x1234);
  }
});

test('INPROC unreliable send fails with Core NotSupported and never becomes a reliable send', async () => {
  const socket = recordingSocket(false);
  const stream = connected(socket, 'inproc://peer');
  const frame = { header: sendHeader(), payload: Buffer.from('{}') };
  await assert.rejects(() => stream.submitUnreliableFrame(frame, 1), (error) =>
    error.cause instanceof ZLinkBackendResultError &&
    error.cause.operation === 'submit' && error.cause.result === SubmitResult.NotSupported
  );
  assert.equal(socket.unreliable.length, 1);
  assert.equal(socket.reliable.length, 0);
});

test('a bound unreliable submission with no capture on the stream uses the slot generation', async () => {
  const socket = recordingSocket();
  const managed = connected(socket, 'tcp://h:1');
  const calls = [];
  const route = {
    actorSlot: 4,
    bindingToken: 'token',
    context: {
      udpBindingGenerationForSlot: () => 9,
      stream: {
        submitUnreliableFrame(frame, channel, slot) {
          calls.push([channel, slot]);
          return managed.submitUnreliableFrame(frame, channel, slot);
        }
      }
    }
  };
  const service = new ZLinkBoundSessionService({
    async route() { return route; },
    async submitCurrent(_actorId, _token, submit) { return submit(route); }
  }, new ZLinkStreamFrameMessageFactory({ flowCreationEnabled: () => false }), {});
  assert.equal((await service.submitLocalBoundSession(
    'actor', {}, 'Snapshot', new Map(), undefined, 5
  )).status, ZLinkSubmitStatus.Submitted);
  assert.deepEqual(calls, [[5, route]]);
  assert.equal(socket.unreliable[0].generation, 9);
  assert.equal(decodeStreamHeader(
    socket.unreliable[0].body.subarray(0, socket.unreliable[0].headerLength)
  ).bindingGeneration, 9);
});
