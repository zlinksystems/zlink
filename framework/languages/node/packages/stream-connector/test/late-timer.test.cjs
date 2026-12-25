const assert = require('node:assert/strict');
const test = require('node:test');
const api = require('../dist');
const { ZlinkStreamFrameCodec } = require('../dist/Runtime/Protocol/ZlinkStreamFrameCodec');
const { ZlinkStreamHeaderCodec } = require('../dist/Runtime/Protocol/ZlinkStreamHeaderCodec');

// A suspended application runs its timers late, after the events that arrived in between.
function suspendTimers(t) {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  t.mock.timers.enable({ apis: ['setTimeout'] });
  return (ms) => {
    now += ms;
  };
}

function frame(kind, name, requestSeq) {
  return ZlinkStreamFrameCodec.encode(
    ZlinkStreamHeaderCodec.encode({
      kind,
      codec: api.ZlinkStreamCodec.Json,
      flags:
        requestSeq === undefined
          ? api.ZlinkStreamHeaderFlags.None
          : api.ZlinkStreamHeaderFlags.HasRequestSeq,
      requestSeq,
      name,
      metadata: api.ZlinkStreamMetadataMap.empty
    }),
    new TextEncoder().encode('{"value":1}')
  );
}

async function connected() {
  let deliver;
  const written = [];
  const connection = {
    read: () => new Promise((resolve) => (deliver = resolve)),
    write: async (bytes) => void written.push(bytes),
    close: async () => deliver?.(undefined)
  };
  const connector = api.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://late-timer.invalid',
    dispatchMode: api.ZlinkStreamDispatchMode.Immediate,
    heartbeat: { enabled: false },
    reconnect: { enabled: false },
    transportFactory: { connect: async () => connection }
  });
  await connector.connect();
  return { connector, written, deliver: (bytes) => deliver(bytes) };
}

test('a socket that opens after the connect deadline fails the connect and is closed', async (t) => {
  const original = globalThis.WebSocket;
  t.after(() => {
    globalThis.WebSocket = original;
  });
  const advance = suspendTimers(t);
  let socket;
  globalThis.WebSocket = class extends EventTarget {
    closed = 0;
    constructor() {
      super();
      socket = this;
    }
    close() {
      this.closed += 1;
    }
  };
  const connector = api.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://late-timer.invalid',
    connectTimeoutMs: 100,
    heartbeat: { enabled: false },
    reconnect: { enabled: false }
  });
  const connecting = connector.connect();
  while (socket === undefined) await Promise.resolve();
  advance(100);
  socket.dispatchEvent(new Event('open'));
  await assert.rejects(
    connecting,
    (error) => error.error.code === api.ZlinkStreamErrorCode.ConnectTimeout
  );
  assert.equal(socket.closed, 1);
  await connector.close();
});

test('a socket that opens after its connect was canceled is closed again', async () => {
  const original = globalThis.WebSocket;
  let socket;
  globalThis.WebSocket = class extends EventTarget {
    closed = 0;
    constructor() {
      super();
      socket = this;
    }
    close() {
      this.closed += 1;
    }
  };
  try {
    const connector = api.zlinkStreamConnectorFactory.create({
      endpoint: 'ws://late-timer.invalid',
      reconnect: { enabled: false }
    });
    const cancel = new AbortController();
    const connecting = connector.connect(cancel.signal);
    while (socket === undefined) await Promise.resolve();
    cancel.abort();
    await assert.rejects(
      connecting,
      (error) => error.error?.code === api.ZlinkStreamErrorCode.Disconnected
    );
    assert.equal(socket.closed, 1);
    socket.dispatchEvent(new Event('open'));
    assert.equal(socket.closed, 2);
    await connector.close();
  } finally {
    globalThis.WebSocket = original;
  }
});

test('a message that arrives after the deadline of a wait does not complete the wait', async (t) => {
  const { connector, deliver } = await connected();
  try {
    const advance = suspendTimers(t);
    const waiting = connector.waitFor('Push').timeout(100).submit();
    await new Promise(setImmediate);
    advance(100);
    deliver(frame(api.ZlinkStreamMessageKind.Send, 'Push'));
    await assert.rejects(waiting, /No 'Push' message arrived within 100ms/);
  } finally {
    await connector.close();
  }
});

test('a reply that arrives after the deadline of its request does not complete the request', async (t) => {
  const { connector, deliver, written } = await connected();
  try {
    const advance = suspendTimers(t);
    const request = connector.request({ value: 1 }).packetName('Ask').timeout(100).submit();
    while (written.length === 0) await new Promise(setImmediate);
    const header = ZlinkStreamHeaderCodec.decode(ZlinkStreamFrameCodec.decode(written[0]).header);
    advance(100);
    deliver(frame(api.ZlinkStreamMessageKind.Response, 'Ask', header.requestSeq));
    await assert.rejects(
      request,
      (error) => error.error.code === api.ZlinkStreamErrorCode.RequestTimeout
    );
  } finally {
    await connector.close();
  }
});
