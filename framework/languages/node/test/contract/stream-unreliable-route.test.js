const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkManagedStream } = require('../../packages/framework/dist/runtime/streams/managed-stream');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const { ZLinkSubmitStatus } = require('../../packages/framework/dist/runtime/messaging/submission-result');
const {
  ZLinkStreamMessageKind, ZLinkStreamCodec, encodeStreamFrame, decodeStreamFrame, decodeStreamHeader
} = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  captureBoundSessionSubmission
} = require('../../packages/framework/dist/runtime/streams/bound-session-response-target');

// Spec stream-connector 32 §5.1: the path of an unreliable send is chosen from the connection's
// transport, which Core reports in ConnectionReady. UDP keeps Send plus the Core prefix; every
// byte-stream transport sends kind 6; INPROC fails; there is no reliable fallback.

function sendHeader(slot) {
  return {
    kind: ZLinkStreamMessageKind.Send, codec: ZLinkStreamCodec.Json, flags: 0,
    name: 'Snapshot', metadata: new Map(), actorSlot: slot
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
      return accept;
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

test('an unreliable send before the route is known throws and writes nothing', async () => {
  const socket = recordingSocket();
  const stream = new ZLinkManagedStream(socket, 'session');
  const frame = ZLinkBufferMessage.from(encodeStreamFrame(sendHeader(), Buffer.from('{}')));
  try {
    await assert.rejects(() => stream.submitRaw(frame, 1), /route is not known/);
    assert.equal(socket.unreliable.length, 0);
    assert.equal(socket.reliable.length, 0);
  } finally {
    frame.close();
  }
});

test('TCP session unreliable send reaches Core as a kind 6 header with the chosen channel', async () => {
  const socket = recordingSocket();
  const stream = connected(socket, 'tcp://127.0.0.1:1');
  const frame = ZLinkBufferMessage.from(encodeStreamFrame(sendHeader(), Buffer.from('{"a":1}')));
  try {
    assert.equal((await stream.submitRaw(frame, 9)).status, ZLinkSubmitStatus.Submitted);
  } finally {
    frame.close();
  }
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

test('UDP session unreliable send keeps the Send header for the Core prefix', async () => {
  const socket = recordingSocket();
  const stream = connected(socket, 'udp://127.0.0.1:1');
  const bytes = encodeStreamFrame(sendHeader(), Buffer.from('{}'));
  const frame = ZLinkBufferMessage.from(bytes);
  try {
    await stream.submitRaw(frame, 2);
  } finally {
    frame.close();
  }
  const { header } = decodeStreamFrame(bytes);
  assert.deepEqual(socket.unreliable.map((sent) => [sent.channel, sent.generation, sent.headerLength]), [
    [2, 0, header.length]
  ]);
  assert.deepEqual(socket.unreliable[0].body, Buffer.from(bytes.subarray(6)));
});

test('bound Actor unreliable send carries the slot generation read in the Session turn', async () => {
  const slot = { actorSlot: 0x1234, context: { udpBindingGenerationForSlot: () => 0x5678 } };
  for (const [address, kind, headerGeneration] of [
    ['tcp://h:1', ZLinkStreamMessageKind.Unreliable, 0x5678],
    ['udp://h:1', ZLinkStreamMessageKind.Send, undefined]
  ]) {
    const socket = recordingSocket();
    const stream = connected(socket, address);
    const frame = ZLinkBufferMessage.from(encodeStreamFrame(sendHeader(0x1234), Buffer.from('{}')));
    try {
      await stream.captureBoundSessionSubmission('actor', 3, slot)(frame);
    } finally {
      frame.close();
    }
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
  const frame = ZLinkBufferMessage.from(encodeStreamFrame(sendHeader(), Buffer.from('{}')));
  try {
    const outcome = await stream.submitRaw(frame, 1).then(
      (result) => result,
      (error) => error
    );
    assert.notEqual(outcome.status, ZLinkSubmitStatus.Submitted, 'unreliable send on INPROC must fail');
    assert.equal(socket.unreliable.length, 1);
    assert.equal(socket.reliable.length, 0);
  } finally {
    frame.close();
  }
});

test('a bound unreliable submission with no capture on the stream uses the slot generation', async () => {
  // Before: the fallback called submitRaw(payload, channel), which sends with generation 0.
  const calls = [];
  const slot = { actorSlot: 4, context: { udpBindingGenerationForSlot: () => 9 } };
  const stream = {
    async submitRaw(payload, channel, boundSlot) {
      calls.push([payload, channel, boundSlot]);
      return { status: ZLinkSubmitStatus.Submitted };
    }
  };
  const payload = {};
  await captureBoundSessionSubmission({ stream }, 'actor', 5, slot)(payload);
  assert.deepEqual(calls, [[payload, 5, slot]]);
  // The slot's generation is read at submit time inside the Session turn, never defaulted to 0.
  const socket = recordingSocket();
  const managed = connected(socket, 'tcp://h:1');
  const frame = ZLinkBufferMessage.from(encodeStreamFrame(sendHeader(4), Buffer.from('{}')));
  try {
    await managed.submitRaw(frame, 5, slot);
  } finally {
    frame.close();
  }
  assert.equal(socket.unreliable[0].generation, 9);
  assert.equal(decodeStreamHeader(
    socket.unreliable[0].body.subarray(0, socket.unreliable[0].headerLength)
  ).bindingGeneration, 9);
});
