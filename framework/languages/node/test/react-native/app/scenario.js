import { fromMsgPack, toMsgPack } from '@zlink-systems/framework-codec-msgpack';
import { createZlinkStreamProtobufCodec } from '@zlink-systems/framework-codec-protobuf';
import {
  fromJson,
  toJson,
  ZlinkStreamConnectionState,
  ZlinkStreamDispatchMode,
  ZlinkStreamTransport,
  zlinkStreamConnectorFactory
} from '@zlink-systems/stream-connector';
import messages from './messages';
import { streamEndpointCases } from './stream-endpoint-cases';

const { TextMessage } = messages;
// The emulator reaches the loopback address of its host through 10.0.2.2.
const endpoint = 'ws://10.0.2.2:18831';
const text = '안녕하세요 👋🏽 👨‍👩‍👧‍👦 zlink';

export async function run() {
  const passed = [];
  let step = 'import';
  let connector;
  let protobufConnector;
  try {
    const done = (next) => {
      passed.push(step);
      step = next;
    };
    // Metro loads each package at the first use of one of its exports.
    for (const load of [toMsgPack, createZlinkStreamProtobufCodec, zlinkStreamConnectorFactory]) {
      equal(load === undefined, false);
    }

    done('messagepack');
    // Long enough for the MessagePack library to use its text decoder.
    const long = text.repeat(20);
    equal(fromMsgPack(toMsgPack({ value: long })).value, long);

    done('endpoint validation');
    for (const { endpoint: candidate, outcome } of streamEndpointCases) {
      equal(`${candidate}: ${endpointOutcome(candidate)}`, `${candidate}: ${outcome}`);
    }

    done('connect');
    connector = create();
    await connector.connect();

    done('json request and push');
    await echo(connector, 'EchoPush', { value: text }, 'EchoReq');

    done('protobuf request and push');
    protobufConnector = create(createZlinkStreamProtobufCodec(TextMessage));
    await protobufConnector.connect();
    await echo(protobufConnector, 'TextMessage', TextMessage.create({ value: text }));
    await protobufConnector.close();

    done('reconnect');
    const reconnected = nextReconnect(connector);
    await echo(connector, 'EchoPush', { value: 'restart-server' }, 'EchoReq');
    await reconnected;
    await echo(connector, 'EchoPush', { value: `${text} again` }, 'EchoReq');

    done('close');
    await connector.close();
    equal(connector.state, ZlinkStreamConnectionState.Closed);

    done('');
    return { ok: true, passed, runtime: runtime(), timing: timing() };
  } catch (error) {
    void protobufConnector?.close();
    void connector?.close();
    return { ok: false, passed, step, error: String(error), runtime: runtime() };
  }
}

function create(codec) {
  return zlinkStreamConnectorFactory.create({
    endpoint,
    codec,
    dispatchMode: ZlinkStreamDispatchMode.Immediate,
    reconnect: { enabled: true, maxAttempts: null, initialDelayMs: 100, maxDelayMs: 500 }
  });
}

function endpointOutcome(candidate) {
  try {
    const { options } = zlinkStreamConnectorFactory.create({ endpoint: candidate });
    return options.transport === ZlinkStreamTransport.WebSocket ? 'ws' : 'wss';
  } catch ({ message }) {
    if (message.includes('supports only')) return 'unsupported';
    return message.includes('empty') ? 'empty' : 'invalid';
  }
}

async function echo(connector, pushName, message, packetName = pushName) {
  const push = connector.waitFor(pushName).submit();
  const reply = await connector.request(message).packetName(packetName).submit();
  equal(reply.value, message.value);
  equal((await push).payload.value, message.value);
}

function nextReconnect(connector) {
  return new Promise((resolve) => {
    connector.onConnectionStateChanged((change) => {
      if (
        change.previous === ZlinkStreamConnectionState.Reconnecting &&
        change.current === ZlinkStreamConnectionState.Connected
      ) {
        resolve();
      }
    });
  });
}

function equal(actual, expected) {
  if (actual !== expected) {
    throw new Error(`expected ${JSON.stringify(expected)}, received ${JSON.stringify(actual)}`);
  }
}

function runtime() {
  return {
    hermes: typeof HermesInternal === 'object',
    textDecoder: typeof TextDecoder,
    bytecode: globalThis.HermesInternal?.getRuntimeProperties?.()['Bytecode Version']
  };
}

function timing() {
  const result = {};
  for (const size of [64, 1024, 65536]) {
    for (const [kind, unit] of [['ascii', 'a'], ['korean', '한']]) {
      const value = { v: unit.repeat(Math.floor(size / (kind === 'ascii' ? 1 : 3))) };
      const encoded = toJson(value);
      const rounds = Math.max(5, Math.floor(400000 / size));
      const start = performance.now();
      for (let i = 0; i < rounds; i += 1) fromJson(encoded);
      result[`${kind}${size}us`] = (((performance.now() - start) * 1000) / rounds).toFixed(1);
    }
  }
  return result;
}
