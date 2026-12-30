const assert = require('node:assert/strict');
const childProcess = require('node:child_process');
const crypto = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { pathToFileURL } = require('node:url');
const test = require('node:test');
const { buildSync } = require('esbuild');

const connector = require('../../packages/stream-connector/dist');
const protocolCodecs = require('./helpers/stream-protocol-codecs');
const msgpack = require('../../packages/framework-codec-msgpack/dist');
const protobuf = require('../../packages/framework-codec-protobuf/dist');
const msgpackFramework = require('../../packages/framework-codec-msgpack/dist/server/framework.cjs');
const { createPbjsFixture } = require('./helpers/pbjs-fixture');

test('stream connector messagepack codec encodes and decodes payloads', () => {
  const payload = msgpack.toMsgPack({ ready: true });

  assert.equal(payload.codec, connector.ZlinkStreamCodec.MessagePack);
  assert.notEqual(Buffer.from(payload.payload).toString('utf8'), '{"ready":true}');
  assert.deepEqual(msgpack.fromMsgPack(payload), { ready: true });
  assert.throws(
    () => msgpack.fromMsgPack({ codec: connector.ZlinkStreamCodec.Json, payload: new Uint8Array() }),
    /not MessagePack/
  );
});

test('stream connector messagepack codec decodes replies through connector', async () => {
  const transportFactory = new MemoryTransportFactory();
  const instance = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://browser.test/stream',
    transportFactory,
    codec: msgpack.zlinkStreamMessagePackCodec
  });

  try {
    await instance.connect();
    const pending = instance.request(new Join()).timeout(1000).submit();

    const requestFrame = protocolCodecs.ZlinkStreamFrameCodec.decode(transportFactory.connection.frames[0]);
    const requestHeader = protocolCodecs.ZlinkStreamHeaderCodec.decode(requestFrame.header);
    transportFactory.connection.pushFrame(protocolCodecs.ZlinkStreamFrameCodec.encode(
      protocolCodecs.ZlinkStreamHeaderCodec.encode({
        kind: connector.ZlinkStreamMessageKind.Response,
        codec: connector.ZlinkStreamCodec.MessagePack,
        flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq,
        requestSeq: requestHeader.requestSeq,
        name: 'Join',
        metadata: connector.ZlinkStreamMetadataMap.empty
      }),
      msgpack.toMsgPack({ accepted: true }).payload
    ));

    await instance.dispatch();
    assert.deepEqual(await pending, { accepted: true });
  } finally {
    // A connected connector holds its heartbeat interval until close().
    await instance.close();
  }
});

test('stream connector protobuf codec uses supplied protobuf type', () => {
  const type = createLengthPrefixedJsonType();
  const payload = protobuf.toProto(new type({ ready: true }), type);

  assert.equal(payload.codec, connector.ZlinkStreamCodec.Protobuf);
  assert.deepEqual(protobuf.fromProto(payload, type), { ready: true });
  assert.throws(
    () => protobuf.fromProto({ codec: connector.ZlinkStreamCodec.Raw, payload: new Uint8Array() }, type),
    /not Protobuf/
  );
});

test('request submit receives a Protobuf reply constructor through the existing codec', async () => {
  const type = createLengthPrefixedJsonType();
  class Reply {
    static encode(value) { return type.encode(value); }
    static decode(bytes) { return Object.assign(new Reply(), type.decode(bytes)); }
  }
  const transportFactory = new MemoryTransportFactory();
  const instance = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://browser.test/stream', transportFactory,
    codec: protobuf.createZlinkStreamProtobufCodec(type)
  });
  try {
    await instance.connect();
    const pending = instance.request(new Join()).submit(Reply);
    assert.ok(pending instanceof Promise);
    const request = protocolCodecs.ZlinkStreamFrameCodec.decode(transportFactory.connection.frames[0]);
    const header = protocolCodecs.ZlinkStreamHeaderCodec.decode(request.header);
    transportFactory.connection.pushFrame(protocolCodecs.ZlinkStreamFrameCodec.encode(
      protocolCodecs.ZlinkStreamHeaderCodec.encode({
        kind: connector.ZlinkStreamMessageKind.Response, codec: connector.ZlinkStreamCodec.Protobuf,
        flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq, requestSeq: header.requestSeq,
        name: 'Reply', metadata: connector.ZlinkStreamMetadataMap.empty
      }), protobuf.toProto(new type({ rank: 7 }), type).payload
    ));
    await instance.dispatch();
    const reply = await pending;
    assert.ok(reply instanceof Reply);
    assert.equal(reply.rank, 7);
  } finally { await instance.close(); }
});

test('request submitCallback receives a Protobuf reply constructor through the existing codec', async () => {
  const type = createLengthPrefixedJsonType();
  class Reply {
    static encode(value) { return type.encode(value); }
    static decode(bytes) { return Object.assign(new Reply(), type.decode(bytes)); }
  }
  const transportFactory = new MemoryTransportFactory();
  const instance = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://browser.test/stream', transportFactory,
    dispatchMode: connector.ZlinkStreamDispatchMode.Manual,
    codec: protobuf.createZlinkStreamProtobufCodec(type)
  });
  try {
    await instance.connect();
    let complete;
    const pending = new Promise(resolve => { complete = resolve; });
    instance.request(new Join()).submitCallback(Reply, complete);
    assert.ok(pending instanceof Promise);
    const request = protocolCodecs.ZlinkStreamFrameCodec.decode(transportFactory.connection.frames[0]);
    const header = protocolCodecs.ZlinkStreamHeaderCodec.decode(request.header);
    transportFactory.connection.pushFrame(protocolCodecs.ZlinkStreamFrameCodec.encode(
      protocolCodecs.ZlinkStreamHeaderCodec.encode({
        kind: connector.ZlinkStreamMessageKind.Response, codec: connector.ZlinkStreamCodec.Protobuf,
        flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq, requestSeq: header.requestSeq,
        name: 'Reply', metadata: connector.ZlinkStreamMetadataMap.empty
      }), protobuf.toProto(new type({ rank: 7 }), type).payload
    ));
    await instance.dispatch();
    const result = await pending;
    assert.equal(result.isSuccess, true);
    const reply = result.value;
    assert.ok(reply instanceof Reply);
    assert.equal(reply.rank, 7);
  } finally { await instance.close(); }
});

for (const mode of ['promise-default', 'promise-signal', 'callback-raw', 'callback-decode-error']) {
  test(`request submission preserves ${mode} behavior through one codec path`, async () => {
    const type = createLengthPrefixedJsonType();
    class Reply {}
    const codec = protobuf.createZlinkStreamProtobufCodec(type);
    const decodedTypes = [];
    const failure = { code: connector.ZlinkStreamErrorCode.ValidationFailed, message: 'invalid reply' };
    const decode = codec.decode;
    codec.decode = (payload, messageType) => {
      decodedTypes.push(messageType);
      if (mode === 'callback-decode-error') throw new connector.ZlinkStreamException(failure);
      return decode(payload, messageType);
    };
    const transportFactory = new MemoryTransportFactory();
    const instance = connector.zlinkStreamConnectorFactory.create({
      endpoint: 'ws://browser.test/stream', transportFactory, codec
    });
    try {
      await instance.connect();
      const builder = instance.request(new Join());
      let pending;
      if (mode.startsWith('callback')) {
        pending = new Promise(resolve => {
          if (mode === 'callback-raw') builder.submitCallback(resolve);
          else builder.submitCallback(Reply, resolve);
        });
      } else {
        pending = mode === 'promise-signal'
          ? builder.submit(new AbortController().signal)
          : builder.submit();
      }
      const request = protocolCodecs.ZlinkStreamFrameCodec.decode(transportFactory.connection.frames[0]);
      const header = protocolCodecs.ZlinkStreamHeaderCodec.decode(request.header);
      const encoded = protobuf.toProto(new type({ rank: 7 }), type);
      transportFactory.connection.pushFrame(protocolCodecs.ZlinkStreamFrameCodec.encode(
        protocolCodecs.ZlinkStreamHeaderCodec.encode({
          kind: connector.ZlinkStreamMessageKind.Response, codec: connector.ZlinkStreamCodec.Protobuf,
          flags: connector.ZlinkStreamHeaderFlags.HasRequestSeq, requestSeq: header.requestSeq,
          name: 'Reply', metadata: connector.ZlinkStreamMetadataMap.empty
        }), encoded.payload
      ));
      await instance.dispatch();
      const result = await pending;
      if (mode === 'callback-raw') {
        assert.equal(result.isSuccess, true);
        assert.equal(result.value.codec, encoded.codec);
        assert.deepEqual(result.value.payload, encoded.payload);
        assert.deepEqual(decodedTypes, []);
      } else if (mode === 'callback-decode-error') {
        assert.equal(result.isSuccess, false);
        assert.strictEqual(result.error, failure);
        assert.deepEqual(decodedTypes, [Reply]);
      } else {
        assert.deepEqual(result, { rank: 7 });
        assert.deepEqual(decodedTypes, [undefined]);
      }
      assert.throws(() => builder.submit(), error => error.error.code === connector.ZlinkStreamErrorCode.ValidationFailed);
    } finally { await instance.close(); }
  });
}

test('request submit forwards the reply constructor and cancellation signal independently', async () => {
  class Reply {}
  const transportFactory = new MemoryTransportFactory();
  const instance = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://browser.test/stream', transportFactory,
    codec: protobuf.createZlinkStreamProtobufCodec(createLengthPrefixedJsonType())
  });
  try {
    await instance.connect();
    const controller = new AbortController();
    const pending = instance.request(new Join()).submit(Reply, controller.signal);
    const rejected = assert.rejects(pending);
    controller.abort();
    await rejected;
  } finally { await instance.close(); }
});

test('framework MessagePack deserialization isolates each binary result', () => {
  const serializer = msgpackFramework.createMessagePackSerializer();
  const encoded = serializer.serialize({ bin: Uint8Array.from([1, 2, 3]) });
  const first = serializer.deserialize(encoded);
  first.bin[0] = 9;
  const second = serializer.deserialize(encoded);
  assert.deepEqual([...second.bin], [1, 2, 3]);
});

test('stream connector protobuf codec dispatches typed payloads through connector', async () => {
  const type = createLengthPrefixedJsonType();
  const transportFactory = new MemoryTransportFactory();
  const instance = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://browser.test/stream',
    transportFactory,
    codec: protobuf.createZlinkStreamProtobufCodec(type)
  });
  const received = [];

  instance.on('Notice', (message) => {
    received.push(message.payload);
  });

  try {
    await instance.connect();
    transportFactory.connection.pushFrame(protocolCodecs.ZlinkStreamFrameCodec.encode(
      protocolCodecs.ZlinkStreamHeaderCodec.encode({
        kind: connector.ZlinkStreamMessageKind.Send,
        codec: connector.ZlinkStreamCodec.Protobuf,
        flags: connector.ZlinkStreamHeaderFlags.None,
        name: 'Notice',
        metadata: connector.ZlinkStreamMetadataMap.empty
      }),
      protobuf.toProto(new type({ notice: 1 }), type).payload
    ));

    await instance.dispatch();
    assert.deepEqual(received, [{ notice: 1 }]);
  } finally {
    // A connected connector holds its heartbeat interval until close().
    await instance.close();
  }
});

test('static Protobuf validation rejects unknown fields before connector writes', async (t) => {
  const generate = createPbjsFixture(t);
  for (const [filename, options, verifiesValues] of [
    ['connector-static.js', [], true],
    ['connector-static-no-verify.js', ['--no-verify'], false]
  ]) {
    const generated = require(generate(filename, options)).zlink.codec.generated;
    const frames = [];
    const client = connector.zlinkStreamConnectorFactory.create({
      endpoint: 'ws://127.0.0.1:19000',
      codec: protobuf.createZlinkStreamProtobufCodec(generated.Ping),
      nameResolver: { resolve: () => 'ping' },
      transportFactory: {
        async connect() {
          return {
            async write(frame) { frames.push(frame); },
            async read() {},
            async close() {}
          };
        }
      }
    });
    try {
      await client.connect();
      await client.send({}, generated.Ping).submit();
      assert.throws(
        () => client.send({ extra: undefined }, generated.Ping),
        (failure) =>
          failure instanceof connector.ZlinkStreamException &&
          failure.error.code === connector.ZlinkStreamErrorCode.ValidationFailed
      );
      assert.equal(frames.length, 1, `${filename} rejects an undeclared field before write`);

      const defaults = protobuf.createZlinkStreamProtobufCodec(generated.Defaults);
      const validOneof = protobuf.createZlinkStreamProtobufCodec(generated.Kept);
      assert.doesNotThrow(() => defaults.encode({}), `${filename} accepts default-valued message`);
      assert.doesNotThrow(() => validOneof.encode({ text: 'ok' }), `${filename} accepts valid oneof`);
      if (verifiesValues) {
        assert.throws(() => validOneof.encode({ text: 7 }), TypeError, `${filename} rejects invalid oneof`);
      } else {
        assert.doesNotThrow(() => validOneof.encode({ text: 7 }), `${filename} checks field names only`);
      }
    } finally {
      await client.close();
    }
  }
});

test('typed wait surfaces forward the awaited constructor to the protobuf codec', async () => {
  const wireType = createLengthPrefixedJsonType();
  class TypeA {
    constructor(data) {
      this.alpha = data.alpha ?? 'wrong-default';
    }
    static encode(value) { return wireType.encode(value); }
    static decode(bytes) { return new TypeA(wireType.decode(bytes)); }
  }
  class TypeB {
    static get packetName() { return 'wire.type-b'; }
    constructor(data) {
      this.beta = data.beta;
    }
    static encode(value) { return wireType.encode(value); }
    static decode(bytes) { return new TypeB(wireType.decode(bytes)); }
  }
  const baseCodec = protobuf.createZlinkStreamProtobufCodec(TypeA);
  const decodeCalls = [];
  const codec = {
    encode: (payload, messageType) => baseCodec.encode(payload, messageType),
    decode: (payload, messageType) => {
      const value = baseCodec.decode(payload, messageType);
      decodeCalls.push({ messageType, value });
      return value;
    }
  };
  const pushProtobuf = (connection, name, value, MessageType = TypeB) => {
    connection.pushFrame(protocolCodecs.ZlinkStreamFrameCodec.encode(
      protocolCodecs.ZlinkStreamHeaderCodec.encode({
        kind: connector.ZlinkStreamMessageKind.Send,
        codec: connector.ZlinkStreamCodec.Protobuf,
        flags: connector.ZlinkStreamHeaderFlags.None,
        name,
        metadata: connector.ZlinkStreamMetadataMap.empty
      }),
      protobuf.toProto(new MessageType(value), MessageType).payload
    ));
  };
  const transportFactory = new MemoryTransportFactory();
  const instance = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://browser.test/stream',
    transportFactory,
    heartbeat: { enabled: false },
    codec
  });
  try {
    await instance.connect();

    // waitFor(TypeB) with where checking TypeB fields skips non-matching beta and returns TypeB.
    decodeCalls.length = 0;
    const waited = instance
      .waitFor(TypeB)
      .where((message) => message.payload instanceof TypeB && message.payload.beta === 42)
      .timeout(1000)
      .submit();
    pushProtobuf(transportFactory.connection, 'wire.type-b', { beta: 1 });
    pushProtobuf(transportFactory.connection, 'wire.type-b', { beta: 42 });
    await instance.dispatch();
    const waitedMessage = await waited;
    assert.ok(waitedMessage.payload instanceof TypeB);
    assert.equal(waitedMessage.payload.beta, 42);
    assert.deepEqual(decodeCalls.map((call) => call.messageType), [TypeB, TypeB]);

    // Consume the skipped beta=1 frame so the sequence check starts from an empty queue.
    const skipped = await instance.waitFor(TypeB).timeout(1000).submit();
    assert.ok(skipped.payload instanceof TypeB);
    assert.equal(skipped.payload.beta, 1);

    // waitForSequence(TypeB) with expect checking TypeB fields decodes every element as TypeB.
    decodeCalls.length = 0;
    const sequence = instance
      .waitForSequence(TypeB)
      .expect((message) => message.payload instanceof TypeB && message.payload.beta === 10)
      .expect((message) => message.payload instanceof TypeB && message.payload.beta === 20)
      .timeout(1000)
      .run();
    pushProtobuf(transportFactory.connection, 'wire.type-b', { beta: 10 });
    await instance.dispatch();
    pushProtobuf(transportFactory.connection, 'wire.type-b', { beta: 20 });
    await instance.dispatch();
    const sequenceMessages = await sequence;
    assert.equal(sequenceMessages.length, 2);
    assert.ok(sequenceMessages.every((message) => message.payload instanceof TypeB));
    assert.deepEqual(sequenceMessages.map((message) => message.payload.beta), [10, 20]);
    assert.deepEqual(decodeCalls.map((call) => call.messageType), [TypeB, TypeB]);

    // expectNone(TypeB) has no predicate in the public contract, but still decodes arrivals as TypeB.
    decodeCalls.length = 0;
    const unexpected = instance.expectNone(TypeB).within(1000).run();
    const unexpectedRejected = assert.rejects(
      () => unexpected,
      (error) => error.error?.code === connector.ZlinkStreamErrorCode.ValidationFailed
    );
    pushProtobuf(transportFactory.connection, 'wire.type-b', { beta: 99 });
    await instance.dispatch();
    await unexpectedRejected;
    assert.equal(decodeCalls.length, 1);
    assert.equal(decodeCalls[0].messageType, TypeB);
    assert.ok(decodeCalls[0].value instanceof TypeB);
    assert.equal(decodeCalls[0].value.beta, 99);

    // Name-only wait keeps default codec interpretation (messageType is undefined -> TypeA).
    decodeCalls.length = 0;
    const namedWait = instance.waitFor('wire.type-b').timeout(1000).submit();
    pushProtobuf(transportFactory.connection, 'wire.type-b', { alpha: 'a-only' }, TypeA);
    await instance.dispatch();
    const namedMessage = await namedWait;
    assert.ok(namedMessage.payload instanceof TypeA);
    assert.equal(namedMessage.payload.alpha, 'a-only');
    assert.deepEqual(decodeCalls.map((call) => call.messageType), [undefined]);
  } finally {
    await instance.close();
  }
});

test('wait surfaces preserve JSON codec and unconfigured codec behavior', async () => {
  class Notice {
    static get packetName() { return 'Notice'; }
  }
  const pushFrame = (connection, name, codecId, bytes) => {
    connection.pushFrame(protocolCodecs.ZlinkStreamFrameCodec.encode(
      protocolCodecs.ZlinkStreamHeaderCodec.encode({
        kind: connector.ZlinkStreamMessageKind.Send,
        codec: codecId,
        flags: connector.ZlinkStreamHeaderFlags.None,
        name,
        metadata: connector.ZlinkStreamMetadataMap.empty
      }),
      bytes
    ));
  };

  // Explicit JSON codec: typed wait forwards the constructor, name-only wait passes undefined.
  const jsonDecodeTypes = [];
  const jsonFactory = new MemoryTransportFactory();
  const jsonConnector = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://browser.test/stream',
    transportFactory: jsonFactory,
    heartbeat: { enabled: false },
    codec: {
      encode: (payload, messageType) => connector.zlinkStreamJsonCodec.encode(payload, messageType),
      decode: (payload, messageType) => {
        jsonDecodeTypes.push(messageType);
        return connector.zlinkStreamJsonCodec.decode(payload, messageType);
      }
    }
  });
  try {
    await jsonConnector.connect();
    const typedWait = jsonConnector
      .waitFor(Notice)
      .where((message) => message.payload.value === 7)
      .timeout(1000)
      .submit();
    pushFrame(jsonFactory.connection, 'Notice', connector.ZlinkStreamCodec.Json,
      new TextEncoder().encode('{"value":7}'));
    await jsonConnector.dispatch();
    assert.deepEqual((await typedWait).payload, { value: 7 });

    const namedWait = jsonConnector.waitFor('Notice').timeout(1000).submit();
    pushFrame(jsonFactory.connection, 'Notice', connector.ZlinkStreamCodec.Json,
      new TextEncoder().encode('{"value":8}'));
    await jsonConnector.dispatch();
    assert.deepEqual((await namedWait).payload, { value: 8 });
    assert.deepEqual(jsonDecodeTypes, [Notice, undefined]);
  } finally {
    await jsonConnector.close();
  }

  // No codec configured: Raw stays encoded payload, Json is still decoded as JSON.
  const bareFactory = new MemoryTransportFactory();
  const bareConnector = connector.zlinkStreamConnectorFactory.create({
    endpoint: 'ws://browser.test/stream',
    transportFactory: bareFactory,
    heartbeat: { enabled: false }
  });
  try {
    await bareConnector.connect();
    const rawNamed = bareConnector.waitFor('Notice').timeout(1000).submit();
    pushFrame(bareFactory.connection, 'Notice', connector.ZlinkStreamCodec.Raw,
      new TextEncoder().encode('raw-1'));
    await bareConnector.dispatch();
    const rawNamedMessage = await rawNamed;
    assert.equal(rawNamedMessage.payload.codec, connector.ZlinkStreamCodec.Raw);
    assert.equal(new TextDecoder().decode(rawNamedMessage.payload.payload), 'raw-1');

    const rawTyped = bareConnector.waitFor(Notice).timeout(1000).submit();
    pushFrame(bareFactory.connection, 'Notice', connector.ZlinkStreamCodec.Raw,
      new TextEncoder().encode('raw-2'));
    await bareConnector.dispatch();
    const rawTypedMessage = await rawTyped;
    assert.equal(rawTypedMessage.payload.codec, connector.ZlinkStreamCodec.Raw);
    assert.equal(new TextDecoder().decode(rawTypedMessage.payload.payload), 'raw-2');

    const jsonNamed = bareConnector.waitFor('Notice').timeout(1000).submit();
    pushFrame(bareFactory.connection, 'Notice', connector.ZlinkStreamCodec.Json,
      new TextEncoder().encode('{"value":9}'));
    await bareConnector.dispatch();
    assert.deepEqual((await jsonNamed).payload, { value: 9 });

    const jsonTyped = bareConnector.waitFor(Notice).timeout(1000).submit();
    pushFrame(bareFactory.connection, 'Notice', connector.ZlinkStreamCodec.Json,
      new TextEncoder().encode('{"value":10}'));
    await bareConnector.dispatch();
    assert.deepEqual((await jsonTyped).payload, { value: 10 });
  } finally {
    await bareConnector.close();
  }
});

test('generated Bingo browser codec is deterministic and round-trips without filesystem lookup', async () => {
  const root = path.resolve(__dirname, '../..');
  const sample = path.join(root, 'samples/Bingo.Ts');
  const generated = path.join(sample, 'Shared/Contracts/bingo-messages.generated.ts');
  const generator = path.join(sample, 'scripts/generate-protobuf-types.js');
  childProcess.execFileSync(process.execPath, [generator], { cwd: sample });
  const first = crypto.createHash('sha256').update(fs.readFileSync(generated)).digest('hex');
  childProcess.execFileSync(process.execPath, [generator], { cwd: sample });
  const second = crypto.createHash('sha256').update(fs.readFileSync(generated)).digest('hex');
  assert.equal(second, first);

  const temporary = fs.mkdtempSync(path.join(os.tmpdir(), 'zlink-bingo-codec-'));
  try {
    const entry = path.join(temporary, 'entry.ts');
    const output = path.join(temporary, 'entry.mjs');
    fs.writeFileSync(entry, [
      `export { bingoProtobuf } from ${JSON.stringify(path.join(sample, 'Shared/Contracts/protobuf-browser-codec.ts'))};`,
      `export { AuthenticateReq, AuthenticatePlayerRes } from ${JSON.stringify(generated)};`
    ].join('\n'));
    buildSync({
      absWorkingDir: root,
      entryPoints: [entry],
      bundle: true,
      platform: 'browser',
      format: 'esm',
      outfile: output,
      logLevel: 'silent'
    });
    const browser = await import(`${pathToFileURL(output).href}?v=${Date.now()}`);
    const authenticate = new browser.AuthenticateReq({ accessToken: 'player-1' });
    const encoded = browser.bingoProtobuf.encode(authenticate, browser.AuthenticateReq);
    assert.equal(encoded.codec, connector.ZlinkStreamCodec.Protobuf);
    assert.deepEqual([...encoded.payload], [10, 8, 112, 108, 97, 121, 101, 114, 45, 49]);
    assert.equal(browser.bingoProtobuf.decode(encoded), encoded);
    const decoded = browser.bingoProtobuf.decode(encoded, browser.AuthenticateReq);
    assert.equal(decoded.constructor, browser.AuthenticateReq);
    assert.equal(decoded.accessToken, 'player-1');

    const player = new browser.AuthenticatePlayerRes({
      accepted: true,
      actorId: 'player-1',
      displayName: 'Player One',
      reason: null
    });
    const playerEncoded = browser.bingoProtobuf.encode(player, browser.AuthenticatePlayerRes);
    const playerDecoded = browser.bingoProtobuf.decode(playerEncoded, browser.AuthenticatePlayerRes);
    assert.equal(playerDecoded.constructor, browser.AuthenticatePlayerRes);
    assert.equal(playerDecoded.actorId, 'player-1');
    assert.equal(playerDecoded.displayName, 'Player One');
    assert.equal(playerDecoded.reason, null);

    const bundle = fs.readFileSync(output, 'utf8');
    assert.doesNotMatch(bundle, /protoPath|loadSync|node:fs|__dirname/);
  } finally {
    fs.rmSync(temporary, { recursive: true, force: true });
  }
});

class MemoryTransportFactory {
  constructor() {
    this.connection = new MemoryConnection();
  }

  async connect() {
    return this.connection;
  }
}

class Join {
  constructor() {
    this.join = true;
  }

  static encode(value) {
    return createLengthPrefixedJsonType().encode(value);
  }

  static decode(bytes) {
    return Object.assign(new Join(), createLengthPrefixedJsonType().decode(bytes));
  }
}

class MemoryConnection {
  constructor() {
    this.frames = [];
    this.inbound = [];
  }

  async write(frame) {
    this.frames.push(frame);
  }

  async read() {
    return this.inbound.shift();
  }

  pushFrame(frame) {
    this.inbound.push(frame);
  }

  async close() {}
}

function createLengthPrefixedJsonType() {
  return class LengthPrefixedJsonType {
    constructor(value) {
      Object.assign(this, value);
    }

    static encode(value) {
      const json = new TextEncoder().encode(JSON.stringify(value));
      return {
        finish() {
          const bytes = new Uint8Array(4 + json.length);
          bytes[0] = (json.length >>> 24) & 0xff;
          bytes[1] = (json.length >>> 16) & 0xff;
          bytes[2] = (json.length >>> 8) & 0xff;
          bytes[3] = json.length & 0xff;
          bytes.set(json, 4);
          return bytes;
        }
      };
    }
    static decode(bytes) {
      const length = bytes[0] * 0x1000000 + ((bytes[1] << 16) | (bytes[2] << 8) | bytes[3]);
      return JSON.parse(new TextDecoder().decode(bytes.subarray(4, 4 + length)));
    }
  };
}
