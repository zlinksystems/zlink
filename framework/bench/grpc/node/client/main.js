// SPDX-License-Identifier: MPL-2.0
'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const grpc = require('@grpc/grpc-js');
const protoLoader = require('@grpc/proto-loader');
const zlink = require('@zlink-systems/zlink');

const { argValue, argInt } = require('../shared/args');
const { BenchPhaseController, startSourceHttp } = require('../shared/bench-http-application');
const header = require('../shared/bench-metric-header');
const rawWire = require('../shared/raw-wire');
const core = require('./bench-core');
const { createFrameworkTransport } = require('./framework-transport');

const PATTERNS = ['request-serial', 'request-window', 'request-backpressure', 'send-saturation'];
const IMPLEMENTATIONS = [
  'grpc-node',
  'zlink-node',
  'zlink-framework-node',
  'zlink-node-json',
  'zlink-framework-node-json'
];

function parseOptions(argv) {
  return {
    implementation: argValue(argv, '--implementation', ''),
    scenario: argValue(argv, '--scenario', ''),
    payloadSize: argInt(argv, '--payload-size', 1024),
    requestWindow: argInt(argv, '--request-window', 100),
    submitConcurrency: argInt(argv, '--submit-concurrency', 8),
    latencySampleLimit: argInt(argv, '--latency-sample-limit', 200000),
    warmup: argInt(argv, '--warmup-seconds', 30),
    drainBoundMs: argInt(argv, '--drain-bound-ms', 30000),
    requestTimeoutMs: argInt(argv, '--request-timeout-ms', 30000),
    routeReadyMs: argInt(argv, '--route-ready-ms', 30000),
    triggerUrl: argValue(argv, '--trigger-url', ''),
    statsUrl: argValue(argv, '--stats-url', ''),
    targetEndpoint: argValue(argv, '--target-endpoint', ''),
    targetCommandEndpoint: argValue(argv, '--target-command-endpoint', ''),
    targetStatsUrl: argValue(argv, '--target-stats-url', ''),
    rawSocket: argValue(argv, '--raw-socket', process.env.RAW_SOCKET || 'router'),
    output: argValue(argv, '--output', 'log/latest'),
    reportFile: argValue(argv, '--report-file', 'report.txt')
  };
}

function validateOptions(options) {
  if (!IMPLEMENTATIONS.includes(options.implementation)) throw new Error('unknown implementation');
  if (options.implementation.endsWith('-json')) {
    require('../shared/game-payload').itemCountForSize(options.payloadSize, options.implementation);
  }
  if (!PATTERNS.includes(options.scenario)) throw new Error('unknown scenario');
  if (
    options.payloadSize < header.HEADER_SIZE ||
    options.requestWindow !== 100 ||
    options.submitConcurrency !== 8 ||
    options.warmup < 0 ||
    options.latencySampleLimit <= 0 ||
    options.drainBoundMs !== 30000 ||
    options.requestTimeoutMs !== 30000 ||
    options.routeReadyMs !== 30000
  ) {
    throw new Error('fixed benchmark options are invalid');
  }
  if (options.rawSocket !== 'router') throw new Error('RAW_SOCKET must remain router');
  validateEndpoint(options.triggerUrl, 'http:', 'trigger URL');
  validateEndpoint(options.statsUrl, 'http:', 'stats URL');
  validateEndpoint(options.targetStatsUrl, 'http:', 'target stats URL');
  validateEndpoint(
    options.targetEndpoint,
    options.implementation === 'grpc-node' ? 'grpc:' : 'tcp:',
    'target endpoint'
  );
  if (options.implementation === 'zlink-node' || options.implementation === 'zlink-node-json') {
    validateEndpoint(options.targetCommandEndpoint, 'tcp:', 'target command endpoint');
  }
}

function validateEndpoint(value, scheme, name) {
  const parsed = scheme === 'grpc:' ? new URL(`grpc://${value}`) : new URL(value);
  if (parsed.protocol !== scheme || parsed.hostname !== '127.0.0.1') {
    throw new Error(`${name} must use ${scheme}//127.0.0.1`);
  }
}

function validateTriggerForCell(trigger, options) {
  if (
    trigger.pattern !== options.scenario ||
    trigger.payloadBytes !== options.payloadSize ||
    trigger.requestWindow !== options.requestWindow ||
    trigger.submitConcurrency !== options.submitConcurrency
  ) {
    throw new Error('trigger values do not match the runner-owned cell configuration');
  }
}

function grpcCall(client, method, body, timeoutMs) {
  return new Promise((resolve, reject) => {
    client[method]({ body }, { deadline: Date.now() + timeoutMs }, (error, reply) => {
      if (error) reject(error);
      else resolve(reply);
    });
  });
}

function createGrpcTransport(options) {
  const definition = protoLoader.loadSync(
    path.join(__dirname, '..', '..', 'proto', 'bench.proto'),
    {
      keepCase: true,
      longs: String,
      enums: String,
      defaults: true,
      oneofs: true,
      bytes: Buffer
    }
  );
  const proto = grpc.loadPackageDefinition(definition).zlink.framework.bench.withgrpc;
  // §10.4: one unary stub per logical stream, all on one channel (one connection),
  // like the raw and Framework rows.
  const channelOwner = new proto.BenchService(
    options.targetEndpoint,
    grpc.credentials.createInsecure()
  );
  const streamCount = options.scenario === 'request-serial' ? 1 : options.submitConcurrency;
  const stubs = Array.from({ length: streamCount }, (_, stream) =>
    stream === 0
      ? channelOwner
      : new proto.BenchService(options.targetEndpoint, grpc.credentials.createInsecure(), {
          channelOverride: channelOwner.getChannel()
        })
  );
  return {
    request: async (stream, payload) => {
      const reply = await grpcCall(
        stubs[stream % stubs.length],
        'Echo',
        payload,
        options.requestTimeoutMs
      );
      return reply.body;
    },
    send: async (stream, payload) => {
      await grpcCall(stubs[stream % stubs.length], 'Command', payload, options.requestTimeoutMs);
    },
    close: async () => {
      grpc.closeClient(channelOwner);
    }
  };
}

class RawBenchSocket {
  constructor(socket, peer) {
    this.socket = socket;
    this.peer = peer;
  }

  static create(context, selfId, peerId, endpoint) {
    const socket = zlink.createRouterSocket(context);
    const peer = zlink.RoutingId.from(Buffer.from(peerId, 'ascii'));
    socket.setRoutingId(zlink.RoutingId.from(Buffer.from(selfId, 'ascii')));
    socket.options.mandatory = true;
    socket.options.setConnectRoutingId(peer);
    socket.connect(endpoint);
    return new RawBenchSocket(socket, peer);
  }

  close() {
    this.socket.close();
  }
}

function createRawTransport(options) {
  const jsonBody = options.implementation === 'zlink-node-json';
  const wire = jsonBody ? require('../shared/raw-json-wire') : rawWire;
  const gamePayload = jsonBody ? require('../shared/game-payload') : undefined;
  const serialize = jsonBody ? wire.encodeGameMessage : wire.encodeBenchPayloadMessage;
  const deserialize = jsonBody ? wire.decodeGameMessage : wire.decodeBenchPayloadBody;
  const createPayload = jsonBody
    ? (size, run, phase, sequence) =>
        gamePayload.createGameMessage(
          size,
          run,
          phase,
          sequence,
          header.nowNs(),
          options.implementation
        )
    : undefined;
  const context = zlink.createContext();
  const ladderL0 = process.env.ZLINK_LADDER_L0_CLIENT === '1'
    && options.implementation === 'zlink-framework-node';
  const frameworkWire = process.env.ZLINK_CROSS_FRAMEWORK_WIRE === '1';
  const ladderL2 = process.env.ZLINK_LADDER_L2_CLIENT === '1'
    && options.implementation === 'zlink-framework-node';
  const ladderL3 = process.env.ZLINK_LADDER_L3_CLIENT === '1'
    && options.implementation === 'zlink-framework-node';
  const ladderL5 = process.env.ZLINK_LADDER_L5_CLIENT === '1'
    && options.implementation === 'zlink-framework-node';
  const ladderL4 = (process.env.ZLINK_LADDER_L4_CLIENT === '1' || ladderL5)
    && options.implementation === 'zlink-framework-node';
  const ownerLane = ladderL5 ? new (require(
    '../../../../languages/node/packages/framework/dist/runtime/execution/state-lane'
  ).ZLinkStateLane)() : null;
  const ladderL3Enabled = ladderL3 || ladderL4;
  const ladderL7 = ladderL5 && process.env.ZLINK_LADDER_L7_CLIENT === '1';
  const runtime = '../../../../languages/node/packages/framework/dist/runtime';
  const requests = ladderL7 ? new (require(runtime + '/foundation/request-runtime').RequestRuntime)() : null;
  const { bindingRequestReply, closeBindingReply } = ladderL7
    ? require(runtime + '/backend/node/node-backend-adapter-support') : {};
  const { remainingRequestTimeout } = ladderL7
    ? require(runtime + '/messaging/request-deadline') : {};
  const { identityRequestReply } = ladderL7
    ? require(runtime + '/messaging/request-result') : {};
  if (process.env.ZLINK_LADDER_L2R_CLIENT === '1'
      && options.implementation === 'zlink-framework-node') {
    rawWire.requireProductionChannelEnvelope();
  }
  if (process.env.ZLINK_LADDER_L3R_CLIENT === '1'
      && options.implementation === 'zlink-framework-node') {
    rawWire.requireProductionServiceWire();
  }
  let nextServiceCorrelation = 1n;
  const peerId = ladderL0 && !frameworkWire ? rawWire.ROUTING_IDS.rawRequestServer : 'bench-server';
  const commandPeerId = frameworkWire && !ladderL0 ? 'bench-server' : rawWire.ROUTING_IDS.rawCommandServer;
  const commandEnvelope = frameworkWire ? rawWire.frameworkEnvelope(3) : wire.REQUEST_ENVELOPE;
  const requestSocket =
    options.scenario === 'send-saturation'
      ? null
      : RawBenchSocket.create(
          context,
          `bench-source-request-${process.pid}`,
          peerId,
          options.targetEndpoint
        );
  // 서버 간 연결은 하나다. `submitConcurrency`는 stream 수이지 연결 수가 아니다.
  // gRPC 행은 channel 하나를 stub 8개가 공유하고 framework 행은 RouteMesh socket 하나를
  // 쓴다. raw만 stream마다 ROUTER를 만들면 `zlink-framework-<lang> / zlink-<lang>`이
  // 계층 비용이 아니라 연결 수 차이를 재게 된다 (#317).
  const sendSockets =
    options.scenario === 'send-saturation'
      ? [
          RawBenchSocket.create(
            context,
            `bench-source-send-${process.pid}`,
            commandPeerId,
            options.targetCommandEndpoint
          )
        ]
      : [];
  const createCompletionPump = (socket) => {
    const poller = zlink.createPoller();
    const events = zlink.createPollEvents(1);
    try {
      poller.add(socket.socket, [zlink.PollEventFlag.PollCompletion], 0);
    } catch (error) {
      events.close();
      poller.close();
      throw error;
    }
    return {
      poll(timeoutMs) {
        poller.wait(events, timeoutMs);
      },
      close() {
        events.close();
        poller.close();
      }
    };
  };
  const requestCompletionPump = requestSocket === null ? null : createCompletionPump(requestSocket);
  const sendCompletionPump = sendSockets.length === 0 ? null : createCompletionPump(sendSockets[0]);

  const awaitCompletion = async (pump, promise) => {
    let outcome = null;
    Promise.resolve(promise).then(
      (value) => {
        outcome = { value };
      },
      (error) => {
        outcome = { error };
      }
    );
    while (outcome === null) {
      pump.poll(core.COMPLETION_POLL_INTERVAL_MS);
      await core.sleepImmediate();
    }
    if ('error' in outcome) throw outcome.error;
    return outcome.value;
  };

  const submitRequest = (payload) => {
    const typedParts = ladderL4
      ? rawWire.encodeProductionTypedChannelPayload(1, { body: payload }, options.requestTimeoutMs)
      : null;
    const body = typedParts === null ? serialize(payload) : typedParts[1];
    const serviceCorrelation = ladderL3Enabled ? nextServiceCorrelation++ : null;
    const channelHeader = typedParts !== null
      ? typedParts[0]
      : ladderL2 || ladderL3
      ? rawWire.encodeProductionChannelHeader(1, options.requestTimeoutMs)
      : frameworkWire ? rawWire.frameworkEnvelope(1) : wire.REQUEST_ENVELOPE;
    const serviceRequest = ladderL3Enabled
      ? rawWire.encodeProductionServiceRequest(true, serviceCorrelation, [channelHeader, body])
      : null;
    if (ownerLane !== null) {
      if (typedParts !== null) body.close();
      if (requests !== null) {
        return ownerLane.run(() => submitRegisteredRequest(serviceRequest, serviceCorrelation));
      }
      return ownerLane.run(() => requestSocket.socket.request(requestSocket.peer)
        .message(serviceRequest.header).message(serviceRequest.frame)
        .timeout(options.requestTimeoutMs).submit())
        .then((submission) => observeRequest(submission, serviceCorrelation));
    }
    const operation = requestSocket.socket.request(requestSocket.peer);
    if (ladderL3Enabled) operation.message(serviceRequest.header).message(serviceRequest.frame);
    else operation.message(channelHeader).message(body);
    const submission = operation.timeout(options.requestTimeoutMs).submit();
    if (typedParts !== null) body.close();
    return observeRequest(submission, serviceCorrelation);
  };

  function submitRegisteredRequest(serviceRequest, correlation) {
    const pending = requests.begin(options.requestTimeoutMs);
    pending.mapCaller((parts) => decodeRequestReply(parts, correlation), identityRequestReply);
    const receiver = {
      operationCompleted: (_id, parts) => {
        if (!pending.complete(parts)) closeBindingReply(parts);
      },
      operationFailed: (_id, error) => pending.fail(error)
    };
    try {
      const submission = requestSocket.socket.request(requestSocket.peer)
        .message(serviceRequest.header).message(serviceRequest.frame)
        .timeout(remainingRequestTimeout('Benchmark request', pending.deadlineMs)).submit();
      bindingRequestReply(submission, receiver, pending);
      return { result: submission.result, admitted: submission.admitted, reply: pending.promise };
    } catch (error) {
      // The lane returns the same failure if the binding threw before returning a submission.
      pending.promise.catch(() => {});
      pending.fail(error);
      throw error;
    }
  }

  function observeRequest(submission, serviceCorrelation) {
    const reply = submission.reply.then((parts) => decodeRequestReply(parts, serviceCorrelation));
    return { result: submission.result, admitted: submission.admitted, reply };
  }

  function decodeRequestReply(parts, serviceCorrelation) {
    let responseParts;
    try {
      responseParts = ladderL3Enabled
        ? rawWire.decodeProductionServiceReply(parts, serviceCorrelation)
        : parts;
      if (responseParts.length !== 2) throw new Error('raw request returned an invalid reply part count');
      if (!ladderL4 && (ladderL2 || ladderL3)) {
        const replyHeader = rawWire.decodeProductionChannelHeader(responseParts);
        if (replyHeader.kind !== 2) throw new Error('raw reply channel header is not a response');
      }
      const body = ladderL4
        ? rawWire.decodeProductionTypedReply(responseParts)
        : deserialize(responseParts[responseParts.length - 1].data());
      if (body === null) throw new Error('raw reply protobuf body is invalid');
      return body;
    } finally {
      if (ladderL3Enabled && responseParts !== undefined) {
        for (const part of responseParts) part.close();
      }
      for (const part of parts) part.close();
    }
  }

  const submitSend = (stream, payload) => {
    const socket = sendSockets[stream % sendSockets.length];
    const typedParts = ladderL4
      ? rawWire.encodeProductionTypedChannelPayload(3, { body: payload })
      : null;
    const body = typedParts === null ? serialize(payload) : typedParts[1];
    const channelHeader = typedParts !== null
      ? typedParts[0]
      : ladderL2 || ladderL3
      ? rawWire.encodeProductionChannelHeader(3)
      : commandEnvelope;
    if (ladderL3Enabled) {
      const serviceRequest = rawWire.encodeProductionServiceRequest(false, 0n, [channelHeader, body]);
      if (typedParts !== null) body.close();
      if (ownerLane !== null) {
        return ownerLane.run(() => {
          const submission = socket.socket.send(socket.peer)
            .message(serviceRequest.header).message(serviceRequest.frame).submit();
          if (requests === null || submission.result !== zlink.SubmitResult.Backpressured) {
            return submission;
          }
          const pending = requests.begin(undefined);
          void submission.admitted.then(() => pending.complete(), (error) => pending.fail(error));
          return { result: submission.result, admitted: pending.promise };
        });
      }
      return socket.socket.send(socket.peer)
        .message(serviceRequest.header)
        .message(serviceRequest.frame)
        .submit();
    }
    if (typedParts !== null) body.close();
    return socket.socket.send(socket.peer).message(channelHeader).message(body).submit();
  };

  return {
    createPayload,
    request: async (_stream, payload) => {
      const submission = ownerLane === null ? submitRequest(payload) : await submitRequest(payload);
      return awaitCompletion(requestCompletionPump, submission.reply);
    },
    requestSubmission: (_stream, payload) => submitRequest(payload),
    queuedSubmit: ladderL5,
    requestCompletionPump,
    awaitSendCompletion: (promise) => awaitCompletion(sendCompletionPump, promise),
    send: async (stream, payload) => {
      const submission = ownerLane === null ? submitSend(stream, payload) : await submitSend(stream, payload);
      if (submission.result === zlink.SubmitResult.Backpressured) {
        await awaitCompletion(sendCompletionPump, submission.admitted);
      }
    },
    sendSubmission: ladderL5 ? undefined : (stream, payload) => submitSend(stream, payload),
    backpressuredResult: zlink.SubmitResult.Backpressured,
    validateReply: jsonBody
      ? (reply, run, phase, size, sequence) =>
          gamePayload.assertGameMessageStamp(
            reply,
            run,
            phase,
            sequence,
            size,
            options.implementation
          )
      : undefined,
    close: async () => {
      if (ownerLane !== null) await ownerLane.dispose();
      requests?.close();
      requestCompletionPump?.close();
      sendCompletionPump?.close();
      if (requestSocket !== null) requestSocket.close();
      for (const socket of sendSockets) socket.close();
      context.close();
    }
  };
}

async function createTransport(options) {
  const transport =
    options.implementation === 'grpc-node'
      ? createGrpcTransport(options)
      : options.implementation === 'zlink-framework-node' ||
          options.implementation === 'zlink-framework-node-json'
        ? options.implementation === 'zlink-framework-node'
          && process.env.ZLINK_LADDER_L0_CLIENT === '1'
          && process.env.ZLINK_LADDER_L5_7_CLIENT !== '1'
          ? createRawTransport(options)
          : await createFrameworkTransport(options)
        : createRawTransport(options);
  const probeSize = options.implementation.endsWith('-json') ? options.payloadSize : 1024;
  const probeBody =
    transport.createPayload === undefined
      ? header.createPayloadBytes(probeSize, 1, header.PHASE_WARMUP, 0)
      : transport.createPayload(probeSize, 1, header.PHASE_WARMUP, 0);
  await core.waitForRouteReady(async () => {
    if (options.scenario === 'send-saturation') {
      await transport.send(0, probeBody);
      return;
    }
    const reply = await transport.request(0, probeBody);
    if (typeof transport.validateReply === 'function') {
      transport.validateReply(reply, 1, header.PHASE_WARMUP, probeSize, 0);
    } else if (!header.isExpected(header.decode(reply), 1, header.PHASE_WARMUP, probeSize, 0)) {
      throw new Error('target probe returned an invalid payload');
    }
  }, options.routeReadyMs);
  return transport;
}

async function main() {
  const options = parseOptions(process.argv.slice(2));
  validateOptions(options);
  fs.mkdirSync(options.output, { recursive: true });

  const transport = await createTransport(options);
  let metrics = new core.SourceMetrics(options.latencySampleLimit);
  let ready = true;
  let activeResult = null;
  let warmupAbandoned = 0;
  let controller;
  controller = new BenchPhaseController(
    () => ready,
    () => metrics.snapshot(),
    async (trigger) => {
      validateTriggerForCell(trigger, options);
      metrics = new core.SourceMetrics(options.latencySampleLimit);
      const result = await core.runActive(transport, metrics, options, trigger);
      if (trigger.phase === 'warmup') {
        warmupAbandoned = result.abandoned;
        return;
      }
      activeResult = result;
      activeResult.warmup_abandoned = warmupAbandoned;
      await writeResult(options, controller.lastTrigger, activeResult);
    }
  );
  const httpServers = await startSourceHttp(options.triggerUrl, options.statsUrl, controller);
  process.stderr.write(
    `[source] implementation=${options.implementation} trigger=${options.triggerUrl}` +
      ` stats=${options.statsUrl} target=${options.targetEndpoint}\n`
  );

  let stopping = false;
  const stop = async () => {
    if (stopping) return;
    stopping = true;
    ready = false;
    await httpServers.close();
    await transport.close();
  };
  process.on('SIGTERM', () => {
    stop().then(() => process.exit(0));
  });
  process.on('SIGINT', () => {
    stop().then(() => process.exit(130));
  });
}

async function writeResult(options, observedTrigger, result) {
  const trigger = {
    runId: observedTrigger.runId,
    cellId: observedTrigger.cellId,
    pattern: observedTrigger.pattern,
    payloadBytes: observedTrigger.payloadBytes,
    durationMs: observedTrigger.durationMs,
    warmup: options.warmup,
    endpoint: `${options.triggerUrl}/bench/start`,
    receivedAtUnixMs: observedTrigger.receivedAtUnixMs
  };
  const cell = {
    implementation: options.implementation,
    pattern: options.scenario,
    payload_size: options.payloadSize,
    role: 'source',
    trigger,
    streams: core.streamDescription(
      options.scenario,
      options.requestWindow,
      options.submitConcurrency
    ),
    target_stats: null,
    ...result
  };
  const metadata = await collectMetadata(options);
  fs.writeFileSync(
    path.join(options.output, 'results.json'),
    `${JSON.stringify({ schema: 'with-grpc-cell-v1', metadata, cells: [cell] }, null, 2)}\n`
  );

  const lines = [
    '# with-grpc bench, node server-driven source A',
    `# implementation: ${options.implementation}`,
    `# pattern: ${options.scenario}`,
    `# payload_size: ${options.payloadSize}`,
    `# warmup: ${options.warmup}`,
    ''
  ];
  for (const error of result.client_error_summary) {
    lines.push(`client_error: ${error.type}: ${error.message} (${error.count})`);
  }
  if (result.client_error_other_count !== 0) {
    lines.push(`client_error_other: ${result.client_error_other_count}`);
  }
  const metrics = {
    throughput: result.throughput_per_second,
    bandwidth: result.bandwidth_mb_s,
    latency: result.latency_mean_ms,
    latency_p95: result.latency_p95_ms,
    latency_p99: result.latency_p99_ms,
    client_cpu_percent: result.client_cpu_percent,
    client_memory_mb: result.client_memory_mb,
    server_cpu_percent: result.server_cpu_percent,
    server_memory_mb: result.server_memory_mb
  };
  const scenario = `${options.implementation}-${options.scenario}`;
  for (const [name, value] of Object.entries(metrics)) {
    lines.push(
      `RESULT,current,${scenario},local,${options.payloadSize},${name},${value.toFixed(3)}`
    );
  }
  const text = `${lines.join('\n')}\n`;
  fs.writeFileSync(path.join(options.output, options.reportFile), text);
  process.stdout.write(text);
}

function readPackageVersion(packageName) {
  try {
    const entry = require.resolve(packageName);
    let directory = path.dirname(entry);
    for (let index = 0; index < 8; index++) {
      const candidate = path.join(directory, 'package.json');
      if (fs.existsSync(candidate)) return JSON.parse(fs.readFileSync(candidate, 'utf8')).version;
      directory = path.dirname(directory);
    }
  } catch (error) {
    return 'unknown';
  }
  return 'unknown';
}

async function collectMetadata(options) {
  let commit = 'unknown';
  try {
    commit = execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
  } catch (error) {
    // Provenance is best effort; a missing git executable does not change the cell.
  }
  let targetInfo = {};
  try {
    const response = await fetch(`${options.targetStatsUrl}/bench/info`);
    if (response.ok) targetInfo = await response.json();
  } catch (error) {
    // The stats snapshot remains authoritative when optional info is unavailable.
  }
  return {
    diagnosticsSchema: 'with-grpc-cell-v1',
    language: 'node',
    nodeVersion: process.version,
    grpcJsVersion: require('@grpc/grpc-js/package.json').version,
    protoLoaderVersion: require('@grpc/proto-loader/package.json').version,
    zlinkBindingVersion: readPackageVersion('@zlink-systems/zlink'),
    grpcServerConfiguration:
      targetInfo.serverConfiguration || '@grpc/grpc-js Server, default options, insecure loopback',
    logicalCores: core.LOGICAL_CORES,
    clientSaturationMetric: core.CLIENT_SATURATION_METRIC,
    clientParallelismCeiling: core.CLIENT_PARALLELISM_CEILING,
    cpu: os.cpus()[0] ? os.cpus()[0].model : 'unknown',
    kernel: os.release(),
    commit,
    rawSocket: options.rawSocket,
    warmup: options.warmup,
    requestWindow: options.requestWindow,
    submitConcurrency: options.submitConcurrency,
    triggerUrl: options.triggerUrl,
    statsUrl: options.statsUrl,
    targetEndpoint: options.targetEndpoint,
    targetCommandEndpoint: options.targetCommandEndpoint || null,
    targetStatsUrl: options.targetStatsUrl,
    generatedUtc: new Date().toISOString()
  };
}

main().catch((error) => {
  console.error(error && error.stack ? error.stack : error);
  process.exitCode = 1;
});
