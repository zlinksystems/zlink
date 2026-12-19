const { allocateRecordBuffer, channelRecord, channelFields } = require('./helpers/framework-record');
const { createPublisherRuntime } = require('./fixtures/publisher-runtime');
'use strict';

const { mapZLinkRequestReply, createZLinkRequest } = require('../../packages/framework/dist/runtime/messaging/request-result');

// MFLOW-xxx: message-flow tracing parity (mirrors C++/.NET/Java). Exercises the tracer's
// mode gating (zero-cost off), OpenTelemetry provider output, the live-mode toggle,
// and the stream correlation_id wire round-trip
// (framework <-> connector codecs byte-identical).

const assert = require('node:assert/strict');
const test = require('node:test');
const { encodeChannelHeader, decodeChannelHeader: decodeProtobufChannelHeader } = require('./helpers/protobuf-channel-header');
const {
  ZLinkRuntimeTaskErrorSink,
  ZLinkRuntimeTaskRunner
} = require('../../packages/framework/dist/runtime/execution');

const detachedTaskRunner = new ZLinkRuntimeTaskRunner(
  new ZLinkRuntimeTaskErrorSink(), new AbortController().signal
);
const delivery = require('../../packages/framework/dist/runtime/diagnostics/message-flow-delivery');
const observation = require('./fixtures/message-flow-observation.cjs')(delivery);
const { telemetryRecords, traceRecords } = observation;
const observeTelemetry = () => observation.observed();

const framework = require('../../packages/framework/dist/internal');
const streamProtocol = require('../../packages/framework/dist/runtime/streams/protocol');
const {
  ZLinkStreamFrameMessageFactory
} = require('../../packages/framework/dist/runtime/streams/stream-frame-factory');
const flowContext = require('../../packages/framework/dist/runtime/diagnostics/flow-context');
const channelEnvelope = require('../../packages/framework/dist/runtime/channels/channel-envelope');
const { ZLinkRuntimeRouteTransport } = require('../../packages/framework/dist/runtime/channels/channel-transports');
const { ZLinkBufferMessage } = require('../../packages/framework/dist/runtime/backend/runtime-message');
const {
  ZLinkChannelOutboundOperations
} = require('../../packages/framework/dist/runtime/channels/channel-outbound-operations');
const {
  ZLinkChannelDispatchPipeline
} = require('../../packages/framework/dist/runtime/channels/channel-dispatch-pipeline');
const {
  ZLinkDispatchErrorReporter
} = require('../../packages/framework/dist/runtime/channels/dispatch-error-reporter');
const {
  ServiceStatefulRuntime
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-runtime');
const connector = require('../../packages/stream-connector/dist');
const protocolCodecs = require('./helpers/stream-protocol-codecs');

const { ZLinkMessageFlowTracer, createDiagnosticsContext, createMessageFlowModeCell } = framework;

const ZLinkMessageFlowOutcome = {
  Received: 'received',
  Admitted: 'admitted',
  Dispatched: 'dispatched',
  Completed: 'completed',
  Replied: 'replied',
  Dropped: 'dropped',
  Backpressured: 'backpressured'
};
const ZLinkDispatchErrorSurface = { Channel: 'channel' };
const ZLinkDispatchMessageKind = { Request: 'request' };

function diagnostics(messageFlow, overrides = {}) {
  return {
    messageFlow,
    sampleRate: 1,
    includeMessageSizes: false,
    ...overrides
  };
}

function makeTracer(diagnosticsOptions) {
  const dispatch = { diagnostics: diagnosticsOptions };
  const cell = createMessageFlowModeCell(dispatch);
  const ctx = createDiagnosticsContext(dispatch, undefined, cell);
  return { tracer: new ZLinkMessageFlowTracer(ctx), cell };
}

test.beforeEach(async () => observation.reset());
test.after(() => observation.close());

test('message-flow async and sync controls complete before observation', async () => {
  const host = new framework.ZLinkFrameworkRuntimeHost({
    registration: framework.createFrameworkRegistration()
  });

  await host.setMessageFlowModeAsync('normal');
  assert.equal(host.messageFlowMode(), 'normal');

  host.setMessageFlowMode('detailed');
  assert.equal(host.messageFlowMode(), 'detailed');
});

function receivedEvent() {
  return {
    outcome: ZLinkMessageFlowOutcome.Received,
    surface: ZLinkDispatchErrorSurface.Channel,
    messageKind: ZLinkDispatchMessageKind.Request,
    packetName: 'EchoRequest',
    channelName: 'api',
    correlationId: 'corr-1'
  };
}

test('MFLOW-001 off mode is zero-cost: enabled() false and trace() is a no-op', () => {
  const { tracer } = makeTracer(diagnostics('off'));
  assert.equal(tracer.enabled(ZLinkMessageFlowOutcome.Received), false);
  assert.equal(tracer.enabled(ZLinkMessageFlowOutcome.Dropped), false);
  tracer.trace(receivedEvent());
  assert.equal(tracer.tracedCount, 0);
});

test('MFLOW-002 mode ladder gates phases by severity', () => {
  const errorsOnly = makeTracer(diagnostics('errors')).tracer;
  assert.equal(errorsOnly.enabled(ZLinkMessageFlowOutcome.Dropped), true);
  assert.equal(errorsOnly.enabled(ZLinkMessageFlowOutcome.Received), false);

  const keyTransitions = makeTracer(diagnostics('normal')).tracer;
  assert.equal(keyTransitions.enabled(ZLinkMessageFlowOutcome.Received), true);
  assert.equal(keyTransitions.enabled(ZLinkMessageFlowOutcome.Replied), true);
  assert.equal(keyTransitions.enabled(ZLinkMessageFlowOutcome.Dropped), true);
});

test('message-flow begin reuses its gated trace point instead of allocating per event', () => {
  const { tracer, cell } = makeTracer(diagnostics('normal'));
  const first = tracer.begin(ZLinkMessageFlowOutcome.Received);
  const second = tracer.begin(ZLinkMessageFlowOutcome.Admitted);
  assert.strictEqual(first, second);

  cell.mode = 'detailed';
  assert.notStrictEqual(tracer.begin(ZLinkMessageFlowOutcome.Received), first);
  cell.mode = 'off';
  assert.equal(tracer.begin(ZLinkMessageFlowOutcome.Received), undefined);
});

test('message-flow begin rejects a sampled-out event before its trace DTO is built', () => {
  const { tracer } = makeTracer(diagnostics('normal', { sampleRate: 0 }));
  assert.equal(
    tracer.begin(
      ZLinkMessageFlowOutcome.Received,
      undefined,
      '018f2b63-9d4a-7abc-8def-0123456789ab'
    ),
    undefined
  );
});

test('MFLOW-003/005 standard logger provider receives the structured record', async () => {
  const { tracer } = makeTracer(diagnostics('normal'));
  tracer.trace(receivedEvent());
  assert.equal(tracer.tracedCount, 1);
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1);
  const record = telemetryRecords[0];
  assert.equal(record.eventName, 'zlink.message_flow');
  assert.match(record.body, /^zlink flow: event=zlink\.message_flow /);
  assert.equal(record.attributes.event_id, 'zlink.message_flow');
  assert.equal(record.attributes.phase, 'received');
  assert.equal(record.attributes.surface, 'channel');
  assert.equal(record.attributes.packet_name, 'EchoRequest');
  assert.equal(record.attributes.channel_name, 'api');
  assert.equal(record.attributes.channel_route_kind, 'client_server');
  assert.equal(record.attributes.correlation_id, 'corr-1');
});

test('MFLOW-004 provider failures do not change the message operation', async () => {
  const { tracer } = makeTracer(diagnostics('normal'));
  const beforeFailures = tracer.providerFailureCount;
  await observation.fail();
  assert.doesNotThrow(() => tracer.trace(receivedEvent()));
  await observeTelemetry();
  assert.match(
    observation.fallbackRecords[0],
    /^ZLink telemetry logger provider failed: Error: logger provider failed\\nsecond\\nthird\n$/
  );
  assert.equal(tracer.providerFailureCount - beforeFailures, 1);
});

test('dispatch errors record service-wire command and deepest handler cause', async () => {
  const reporter = new ZLinkDispatchErrorReporter({
    diagnostics: diagnostics('errors'),
    liveMode: { mode: 'errors' }
  });
  reporter.report({
    surface: 'routeMeshChannel',
    messageKind: 'send',
    reason: 'handler_exception',
    action: 'drop',
    channelName: 'play',
    commandId: 34,
    error: new Error('Relocation owner committed, but target publication failed.', {
      cause: new TypeError('Location authority relocation envelope is missing.')
    })
  });

  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1);
  const attributes = traceRecords[0].attributes;
  assert.equal(attributes.command_id, 34);
  assert.equal(attributes.error_type, 'Error');
  assert.equal(
    attributes.error_message,
    'Relocation owner committed, but target publication failed.'
  );
  assert.equal(attributes.error_cause_type, 'TypeError');
  assert.equal(
    attributes.error_cause_message,
    'Location authority relocation envelope is missing.'
  );
});

test('dispatch trace and log share bounded redacted handler details', async () => {
  const errorMessage = `Authorization: Bearer auth Bearer standalone password=p token=t ${'x'.repeat(513)}\n at Secret.Handler`;
  const expectedMessage =
    `Authorization: <redacted> Bearer <redacted> password=<redacted> token=<redacted> ${'x'.repeat(513)}`.slice(
      0,
      512
    );
  const error = new Error(errorMessage);
  error.stack = 'Error: stack trace must not be recorded';
  const reporter = new ZLinkDispatchErrorReporter({
    diagnostics: diagnostics('errors'),
    liveMode: { mode: 'errors' }
  });
  reporter.report({
    surface: 'routeMeshChannel',
    messageKind: 'send',
    reason: 'handler_exception',
    action: 'drop',
    channelName: 'play',
    commandId: 34,
    error
  });

  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1);
  const record = telemetryRecords[0];
  const attributes = traceRecords[0].attributes;
  assert.equal(attributes.command_id, 34);
  assert.equal(attributes.error_type, 'Error');
  assert.equal(attributes.error_message, expectedMessage);
  assert.equal(record.attributes.error_type, 'Error');
  assert.equal(record.attributes.error_message, expectedMessage);
  assert.match(record.body, /error_type=Error/);
  assert.match(record.body, new RegExp(`error_message=${expectedMessage}`));
  assert.doesNotMatch(record.body, /Bearer auth/);
  assert.doesNotMatch(record.body, /Bearer standalone/);
  assert.doesNotMatch(record.body, /password=p/);
  assert.doesNotMatch(record.body, /token=t/);
  assert.doesNotMatch(record.body, /Secret\.Handler/);
});

test('dispatch trace and log keep an empty error message', async () => {
  const reporter = new ZLinkDispatchErrorReporter({
    diagnostics: diagnostics('errors'),
    liveMode: { mode: 'errors' }
  });
  reporter.report({
    surface: 'routeMeshChannel',
    messageKind: 'send',
    reason: 'handler_exception',
    action: 'drop',
    error: new Error('')
  });

  await observeTelemetry();
  assert.equal(traceRecords[0].attributes.error_type, 'Error');
  assert.equal(traceRecords[0].attributes.error_message, '');
  assert.equal(telemetryRecords[0].attributes.error_type, 'Error');
  assert.equal(telemetryRecords[0].attributes.error_message, '');
  assert.match(telemetryRecords[0].body, /error_message=(?: |$)/);
});

test('MFLOW-009 live-mode cell toggles every reader without rebuilding the tracer', () => {
  const { tracer, cell } = makeTracer(diagnostics('off'));
  assert.equal(tracer.enabled(ZLinkMessageFlowOutcome.Received), false);
  cell.mode = 'detailed';
  assert.equal(tracer.enabled(ZLinkMessageFlowOutcome.Received), true);
  cell.mode = 'off';
  assert.equal(tracer.enabled(ZLinkMessageFlowOutcome.Received), false);
});

test('MFLOW-009 reads live mode independently at every transition in one ambient flow', () => {
  const { tracer, cell } = makeTracer(diagnostics('normal'));
  const inbound = {
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound'
  };

  flowContext.runWithFlow(inbound, () => {
    tracer.trace(receivedEvent());
    cell.mode = 'off';
    assert.equal(tracer.enabled(ZLinkMessageFlowOutcome.Dispatched), false);
    tracer.trace({ ...receivedEvent(), outcome: ZLinkMessageFlowOutcome.Dispatched });
  });

  assert.equal(tracer.tracedCount, 1);
  assert.equal(tracer.enabled(ZLinkMessageFlowOutcome.Dispatched), false);
});

test('spec 26 phases and outcomes use the closed vocabulary', async () => {
  const { tracer } = makeTracer(diagnostics('normal', { sampleRate: 0 }));
  const phases = [
    ZLinkMessageFlowOutcome.Admitted,
    ZLinkMessageFlowOutcome.Completed,
    ZLinkMessageFlowOutcome.Backpressured
  ];
  for (const outcome of phases) {
    tracer.trace({ ...receivedEvent(), outcome });
  }

  await observeTelemetry();
  assert.deepEqual(
    telemetryRecords.map((record) => record.attributes.phase),
    ['backpressured']
  );
  assert.equal(telemetryRecords[0].attributes.outcome, 'backpressured');
  assert.equal(traceRecords[0].attributes.outcome, 'backpressured');
});

test('request failure terminals remain visible at Errors level', async () => {
  const { tracer } = makeTracer(diagnostics('errors', { sampleRate: 0 }));
  tracer.trace({
    ...receivedEvent(),
    outcome: 'replyReceived',
    result: 'failed'
  });
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1);
  assert.equal(telemetryRecords[0].attributes.phase, 'reply_received');
  assert.equal(telemetryRecords[0].attributes.outcome, 'failed');
});

for (const deliver of [mapZLinkRequestReply, (result) => createZLinkRequest(() => result)]) {
test(`node direct request records one source flow with sent and reply terminal (${deliver === mapZLinkRequestReply ? 'yield' : 'submit'})`, async () => {
  const { tracer } = makeTracer(diagnostics('normal'));
  let requestParts;
  let failure = false;
  const node = {
    requestToNode(_target, parts) { requestParts = parts; return { high: 1n, low: 1n }; },
    isObjectClientNodeDirectTarget() { return false; }
  };
  const table = {
    submit(operation, _signal, entry, receiver) {
      operation();
      const header = channelEnvelope.decodeChannelHeader(requestParts.map(part => ZLinkBufferMessage.from(part)));
      const parts = failure
        ? []
        : channelEnvelope.encodeChannelReplyParts(header, { ok: true }).map(part => ZLinkBufferMessage.from(part));
      queueMicrotask(() => receiver.operationCompleted(entry.id, { terminalResult: failure ? 101 : 0, failureCode: 0, parts }));
      return entry.promise;
    }
  };
  const transport = new ZLinkRuntimeRouteTransport(
    () => undefined, undefined,
    () => ({ meshNode: () => node, meshCompletionTable: () => table }),
    undefined, undefined, undefined, undefined, () => true, () => tracer
  );

  assert.deepEqual(await deliver(transport.request('mesh', 'target', 'Probe', { value: 1 }, 1000)), { ok: true });
  await observeTelemetry();
  assert.deepEqual(telemetryRecords.map(record => record.attributes.phase), ['sent', 'reply_received']);
  assert.match(telemetryRecords[0].attributes.flow_id, /^[0-9a-f-]{36}$/i);
  assert.match(telemetryRecords[0].attributes.correlation_id, /^[0-9a-f]{32}$/i);
  assert.equal(telemetryRecords[0].attributes.flow_id, telemetryRecords[1].attributes.flow_id);
  assert.equal(telemetryRecords[0].attributes.correlation_id, telemetryRecords[1].attributes.correlation_id);
  assert.equal(telemetryRecords[0].attributes.surface, 'node');
  assert.equal(telemetryRecords[1].attributes.outcome, 'succeeded');

  telemetryRecords.length = 0;
  failure = true;
  await assert.rejects(() => deliver(transport.request('mesh', 'target', 'Probe', { value: 2 }, 1000)));
  await observeTelemetry();
  assert.deepEqual(telemetryRecords.map(record => record.attributes.phase), ['sent', 'reply_received']);
  assert.equal(telemetryRecords[1].attributes.outcome, 'failed');
  assert.equal(telemetryRecords[0].attributes.flow_id, telemetryRecords[1].attributes.flow_id);
  assert.equal(telemetryRecords[0].attributes.correlation_id, telemetryRecords[1].attributes.correlation_id);
  assert.equal(telemetryRecords[1].attributes.error_type, 'ZLinkFrameworkException');
  assert.match(telemetryRecords[1].attributes.error_message, /result 101/);
});

}

test('spec 26 maps every added surface and control without admitting publish as a flow kind', async () => {
  const { tracer } = makeTracer(diagnostics('normal'));
  for (const surface of ['node', 'actorRelocation', 'classicFanout']) {
    tracer.trace({
      ...receivedEvent(),
      surface,
      messageKind: surface === 'actorRelocation' ? 'control' : 'send'
    });
  }
  await observeTelemetry();
  assert.deepEqual(
    telemetryRecords.map((record) => [record.attributes.surface, record.attributes.message_kind]),
    [
      ['node', 'send'],
      ['actor_relocation', 'control'],
      ['classic_fanout', 'send']
    ]
  );
  assert.throws(
    () => tracer.trace({ ...receivedEvent(), messageKind: 'publish' }),
    /fanout publish must not create/i
  );
});

test('spec 26 structured log projection uses only the exact keys', async () => {
  const { tracer } = makeTracer(diagnostics('detailed', { includeMessageSizes: true }));
  tracer.trace({
    ...receivedEvent(),
    channelRouteKind: 'client_server',
    serverRid: 'server-1',
    targetRid: 'target-1',
    messageSize: 42,
    durationSeconds: 0.125
  });
  await observeTelemetry();
  const keys = Object.keys(telemetryRecords[0].attributes).sort();
  //  기록의 attribute 이름은 Message flow tracing 3.2가 고정한다. `zlink flow:` 본문의
  //  축약 key(`kind`, `mesh` …)는 별도 집합이며 본문 문자열에만 쓴다.
  const allowed = [
    'action',
    'activation_state',
    'actor_id',
    'channel_name',
    'channel_route_kind',
    'correlation_id',
    'duration_seconds',
    'event_id',
    'flow_id',
    'flow_origin',
    'instance_spot_type',
    'mesh_name',
    'message_kind',
    'message_size_bytes',
    'outcome',
    'packet_name',
    'phase',
    'reason',
    'server_rid',
    'source_rid',
    'spot_id',
    'surface',
    'target_rid',
    'timestamp',
    'topic'
  ];
  assert.deepEqual(keys, allowed.filter((key) => keys.includes(key)).sort());
  await observeTelemetry();
  assert.equal(telemetryRecords[0].attributes.server_rid, 'server-1');
  assert.equal(traceRecords[0].attributes.duration_seconds, 0.125);
});

test('STREAM flow records carry the server session id through dispatch and reply', async () => {
  const { tracer } = makeTracer(diagnostics('normal'));
  tracer.trace({ ...receivedEvent(), surface: 'streamSession' });
  await observeTelemetry();
  assert.equal(telemetryRecords[0].attributes.stream_session_id, undefined);
  telemetryRecords.length = 0;
  traceRecords.length = 0;
  const inbound = flowContext.createInboundFlow(undefined, undefined, true, 'session-42');
  flowContext.runWithFlow(inbound, () => {
    tracer.trace({
      ...receivedEvent(),
      surface: 'streamSession'
    });
    tracer.trace({
      ...receivedEvent(),
      outcome: ZLinkMessageFlowOutcome.Replied,
      surface: 'streamSession'
    });
  });
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 2);
  for (const record of telemetryRecords) {
    assert.equal(record.attributes.stream_session_id, 'session-42');
    assert.match(record.body, /session=session-42/);
  }
  assert.equal(traceRecords[0].attributes.stream_session_id, 'session-42');
});

test('spec 26 flow-less sampling does not create a flow context and backpressure bypasses sampling', async () => {
  const { tracer } = makeTracer(diagnostics('normal', { sampleRate: 0 }));
  assert.equal(flowContext.currentFlowContext(), undefined);
  tracer.trace({ ...receivedEvent(), sourceMeshGeneration: 17n });
  assert.equal(flowContext.currentFlowContext(), undefined);
  tracer.trace({
    ...receivedEvent(),
    outcome: ZLinkMessageFlowOutcome.Backpressured,
    result: 'backpressured',
    sourceMeshGeneration: 17n
  });
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1);
  assert.equal(telemetryRecords[0].attributes.flow_id, undefined);
});

function assertFlowPublication(index, eventId, fields) {
  const log = telemetryRecords[index];
  const span = traceRecords[index];
  assert.equal(log.eventName, eventId);
  assert.equal(span.eventName, eventId);
  for (const attrs of [log.attributes, span.attributes]) {
    assert.equal(attrs.event_id, eventId);
    for (const [name, value] of Object.entries(fields)) assert.equal(attrs[name], value, name);
  }
  if (fields.flow_id === undefined) assert.doesNotMatch(log.body, /(?:^| )flow=|(?:^| )origin=/);
}

test('Errors reporter omits foreign ambient Flow and session while retaining error', async () => {
  const reporter = new ZLinkDispatchErrorReporter({
    diagnostics: diagnostics('errors'), liveMode: { mode: 'errors' }
  });
  flowContext.runWithFlow({
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound', streamSessionId: 'foreign-normal-session'
  }, () => reporter.report({
    surface: 'channel', messageKind: 'send', reason: 'handler_exception',
    action: 'drop', correlationId: 'report-corr', error: new Error('handler failed')
  }));
  assert.equal(reporter.reportedCount, 1);
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1);
  assert.equal(traceRecords.length, 1);
  assertFlowPublication(0, 'zlink.dispatch_error', {
    phase: undefined, outcome: 'failed', reason: 'handler_exception',
    correlation_id: 'report-corr', flow_id: undefined, flow_origin: undefined,
    stream_session_id: undefined, error_message: 'handler failed'
  });
});

test('Errors reporter removes explicit Flow while retaining correlation', async () => {
  const reporter = new ZLinkDispatchErrorReporter({
    diagnostics: diagnostics('errors'), liveMode: { mode: 'errors' }
  });
  flowContext.runWithFlow({
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound', streamSessionId: 'foreign-normal-session'
  }, () => reporter.report({
    surface: 'channel', messageKind: 'send', reason: 'handler_exception',
    action: 'drop', correlationId: 'explicit-corr',
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ac', flowOrigin: 'Application',
    error: new Error('explicit failure')
  }));
  assert.equal(reporter.reportedCount, 1);
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1);
  assert.equal(traceRecords.length, 1);
  assertFlowPublication(0, 'zlink.dispatch_error', {
    phase: undefined, outcome: 'failed', reason: 'handler_exception',
    correlation_id: 'explicit-corr', flow_id: undefined, flow_origin: undefined,
    stream_session_id: undefined, error_message: 'explicit failure'
  });
});

test('Errors direct drops retain explicit session without borrowing ambient Flow or session', async () => {
  const { tracer } = makeTracer(diagnostics('errors'));
  flowContext.runWithFlow({
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound', streamSessionId: 'foreign-normal-session'
  }, () => {
    tracer.trace({
      ...receivedEvent(), outcome: ZLinkMessageFlowOutcome.Dropped,
      correlationId: 'explicit-drop', errorReason: 'queue_full',
      flowId: '018f2b63-9d4a-7abc-8def-0123456789ac', flowOrigin: 'Application',
      streamSessionId: 'explicit-session'
    });
    tracer.trace({
      ...receivedEvent(), outcome: ZLinkMessageFlowOutcome.Dropped,
      correlationId: 'ambient-drop', errorReason: 'queue_full'
    });
  });
  assert.equal(tracer.tracedCount, 2);
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 2);
  assert.equal(traceRecords.length, 2);
  for (const [index, corr, session] of [
    [0, 'explicit-drop', 'explicit-session'], [1, 'ambient-drop', undefined]
  ]) {
    assertFlowPublication(index, 'zlink.message_flow', {
      phase: 'dropped', outcome: 'dropped', reason: 'queue_full',
      correlation_id: corr, flow_id: undefined, flow_origin: undefined,
      stream_session_id: session
    });
  }
});

test('Normal explicit Flow wins over ambient Flow and absent Flow inherits it', async () => {
  const { tracer } = makeTracer(diagnostics('normal'));
  const ambient = {
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound', streamSessionId: 'ambient-session'
  };
  flowContext.runWithFlow(ambient, () => {
    tracer.trace({
      ...receivedEvent(), correlationId: 'normal-explicit',
      flowId: '018f2b63-9d4a-7abc-8def-0123456789ac', flowOrigin: 'Application'
    });
    tracer.trace({ ...receivedEvent(), correlationId: 'normal-ambient' });
  });
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 2);
  assert.equal(traceRecords.length, 2);
  for (const [index, corr, id, origin] of [
    [0, 'normal-explicit', '018f2b63-9d4a-7abc-8def-0123456789ac', 'application'],
    [1, 'normal-ambient', ambient.flowId, 'inbound']
  ]) {
    assertFlowPublication(index, 'zlink.message_flow', {
      phase: 'received', outcome: 'succeeded', reason: undefined,
      correlation_id: corr, stream_session_id: 'ambient-session',
      flow_id: id, flow_origin: origin
    });
  }
});

test('reporter reads live Errors at begin inside existing Normal Flow scope', async () => {
  const cell = { mode: 'normal' };
  const reporter = new ZLinkDispatchErrorReporter({
    diagnostics: diagnostics('normal'), liveMode: cell
  });
  flowContext.runWithFlow({
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound', streamSessionId: 'foreign-normal-session'
  }, () => {
    cell.mode = 'errors';
    reporter.report({
      surface: 'channel', messageKind: 'send', reason: 'handler_exception',
      action: 'drop', correlationId: 'live-corr', error: new Error('live failure')
    });
  });
  assert.equal(reporter.reportedCount, 1);
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1);
  assert.equal(traceRecords.length, 1);
  assertFlowPublication(0, 'zlink.dispatch_error', {
    phase: undefined, outcome: 'failed', reason: 'handler_exception',
    correlation_id: 'live-corr', flow_id: undefined, flow_origin: undefined,
    stream_session_id: undefined, error_message: 'live failure'
  });
});

test('begin keeps Normal snapshot when live mode changes before trace-point trace', async () => {
  const { tracer, cell } = makeTracer(diagnostics('normal'));
  const ambient = {
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound', streamSessionId: 'ambient-session'
  };
  flowContext.runWithFlow(ambient, () => {
    const point = tracer.begin(ZLinkMessageFlowOutcome.Dropped);
    assert.ok(point);
    cell.mode = 'errors';
    point.trace({
      ...receivedEvent(), outcome: ZLinkMessageFlowOutcome.Dropped,
      correlationId: 'snapshot-corr', errorReason: 'queue_full'
    });
  });
  assert.equal(tracer.tracedCount, 1);
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1);
  assert.equal(traceRecords.length, 1);
  assertFlowPublication(0, 'zlink.message_flow', {
    phase: 'dropped', outcome: 'dropped', reason: 'queue_full',
    correlation_id: 'snapshot-corr', stream_session_id: 'ambient-session',
    flow_id: ambient.flowId, flow_origin: 'inbound'
  });
});

test('dispatch reporter Off gate skips trace formatting and trace-only counters', async () => {
  const reporter = new ZLinkDispatchErrorReporter({
    diagnostics: diagnostics('off'),
    liveMode: { mode: 'off' }
  });
  const error = {};
  Object.defineProperty(error, 'toString', {
    value() {
      throw new Error('error formatting must remain behind the Off gate');
    }
  });
  assert.doesNotThrow(() =>
    reporter.report({
      surface: 'channel',
      messageKind: 'send',
      reason: 'handler_exception',
      action: 'drop',
      error
    })
  );
  assert.equal(reporter.reportedCount, 0);
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 0);
  assert.equal(traceRecords.length, 0);
});

test('channel request completion owner records one terminal for failure, cancellation, and shutdown', async () => {
  const cases = [
    {
      expected: 'failed',
      sockets: {
        async awaitClientDealerForOutbound() {
          return undefined;
        },
        hasKnownClientServerTargets() {
          return false;
        }
      }
    },
    {
      expected: 'cancelled',
      signal: AbortSignal.abort(new Error('cancelled')),
      sockets: {
        async awaitClientDealerForOutbound() {
          throw new Error('must not await');
        },
        hasKnownClientServerTargets() {
          return false;
        }
      }
    },
    {
      expected: 'failed',
      sockets: {
        async awaitClientDealerForOutbound() {
          throw new framework.ZLinkFrameworkException(
            framework.ZLinkFrameworkErrorKind.DeadlineExceeded,
            'request deadline'
          );
        },
        hasKnownClientServerTargets() {
          return true;
        }
      }
    },
    {
      expected: 'shutdown',
      sockets: {
        async awaitClientDealerForOutbound() {
          throw new framework.ZLinkFrameworkException(
            framework.ZLinkFrameworkErrorKind.ShuttingDown,
            'runtime shutdown'
          );
        },
        hasKnownClientServerTargets() {
          return false;
        }
      }
    }
  ];

  for (const scenario of cases) {
    const events = [];
    const operations = new ZLinkChannelOutboundOperations(scenario.sockets, undefined, {
      flowCreationEnabled() {
        return false;
      },
      beginOutbound(outcome) {
        return {
          trace(event) {
            events.push({ outcome, ...event });
          }
        };
      }
    });
    await assert.rejects(() =>
      operations.request('api', 'EchoRequest', { value: 'ping' }, 10, scenario.signal)
    );
    const terminals = events.filter((event) => event.outcome === 'replyReceived');
    assert.equal(terminals.length, 1);
    assert.equal(terminals[0].result, scenario.expected);
  }
});

test('channel request completion owner records success and in-flight cancellation once', async () => {
  const successEvents = [];
  const successDealer = {
    allocateRecord: allocateRecordBuffer,
    request: physicalFlowRequest(async function(parts) {
      const messages = parts.map((part) =>
        typeof part.data === 'function' ? part : bindingMessage(part)
      );
      const header = channelEnvelope.decodeChannelHeader(messages, true, true);
      channelEnvelope.closeMessages(parts);
      return channelEnvelope
        .encodeChannelReplyParts(header, { ok: true }, undefined, allocateRecordBuffer)
        .map((part) => (typeof part.data === 'function' ? part : bindingMessage(part)));
    })
  };
  const success = new ZLinkChannelOutboundOperations(
    {
      async awaitClientDealerForOutbound() {
        return successDealer;
      },
      hasKnownClientServerTargets() {
        return true;
      },
      selectedClientServerRid() {
        return 'server-1';
      }
    },
    undefined,
    {
      flowCreationEnabled() {
        return false;
      },
      beginOutbound(outcome) {
        return {
          trace(event) {
            successEvents.push({ outcome, ...event });
          }
        };
      }
    }
  );
  assert.deepEqual(await success.request('api', 'EchoRequest', { value: 'ping' }, 100), {
    ok: true
  });
  assert.deepEqual(
    successEvents.filter((event) => event.outcome === 'replyReceived').map((event) => event.result),
    ['succeeded']
  );

  const cancelledEvents = [];
  const controller = new AbortController();
  const pendingDealer = {
    allocateRecord: allocateRecordBuffer,
    request: physicalFlowRequest(function(parts) {
      channelEnvelope.closeMessages(parts);
      return new Promise(() => {});
    })
  };
  const pending = new ZLinkChannelOutboundOperations(
    {
      async awaitClientDealerForOutbound() {
        return pendingDealer;
      },
      hasKnownClientServerTargets() {
        return true;
      },
      selectedClientServerRid() {
        return 'server-2';
      }
    },
    undefined,
    {
      flowCreationEnabled() {
        return false;
      },
      beginOutbound(outcome) {
        return {
          trace(event) {
            cancelledEvents.push({ outcome, ...event });
          }
        };
      }
    }
  );
  const operation = pending.request(
    'api',
    'EchoRequest',
    { value: 'ping' },
    100,
    controller.signal
  );
  controller.abort();
  await assert.rejects(operation, /aborted/i);
  assert.deepEqual(
    cancelledEvents
      .filter((event) => event.outcome === 'replyReceived')
      .map((event) => event.result),
    ['cancelled']
  );
});

test('route outbound tracing records the destination as target_rid', async () => {
  const events = [];
  const operations = new ZLinkChannelOutboundOperations(
    {
      routeRouter() {
        return {
          async send(_targetRid, parts) {
            channelEnvelope.closeMessages(parts);
          }
        };
      }
    },
    undefined,
    {
      flowCreationEnabled() {
        return false;
      },
      beginOutbound(outcome) {
        return {
          trace(event) {
            events.push({ outcome, ...event });
          }
        };
      }
    }
  );

  await operations.routeSubmit('mesh', 'target-node', 'Push', { value: 'ping' });

  assert.equal(events.length, 1);
  assert.equal(events[0].targetRid, 'target-node');
  assert.equal(events[0].sourceRid, undefined);
});

test('classic fanout omits normal delivery flow and reports only subscriber-local no-handler', async () => {
  const flows = [];
  const errors = [];
  const pipeline = new ZLinkChannelDispatchPipeline({
    channelName: 'events',
    surface: 'channel',
    dispatchErrors: {
      flow: {
        flowCreationEnabled() {
          return false;
        },
        begin() {
          return {
            trace(event) {
              flows.push(event);
            }
          };
        }
      },
      report(event) {
        errors.push(event);
      }
    }
  });
  await pipeline.dispatchOneWay({
    fields: {
      messageKind: 'publish',
      packetName: 'Changed',
      topic: 'orders'
    },
    envelope: {},
    context: {}
  });
  assert.equal(flows.length, 0);
  assert.equal(errors.length, 1);
  assert.deepEqual(
    {
      surface: errors[0].surface,
      messageKind: errors[0].messageKind,
      reason: errors[0].reason,
      action: errors[0].action,
      channelRouteKind: errors[0].channelRouteKind
    },
    {
      surface: 'classicFanout',
      messageKind: 'send',
      reason: 'no_handler',
      action: 'drop',
      channelRouteKind: undefined
    }
  );
});

test('logical multicast target submission failure reports stale target without changing publish terminal', async () => {
  await observeTelemetry();
  telemetryRecords.length = 0;
  traceRecords.length = 0;
  let readyChecks = 0;
  const raw = {
    setServiceIngress() {},
    reserveLocalIngress: async () => ({ close() {} }),
    topology: {
      peers() {
        return [
          {
            descriptor: {
              nodeRoutingId: 'peer-gone',
              channels: [{ name: 'events', weight: 1 }]
            }
          }
        ];
      }
    },
    isPeerRouteReady() {
      readyChecks += 1;
      return readyChecks === 1;
    },
    async sendService() {
      return false;
    }
  };
  const stateful = new ServiceStatefulRuntime(raw, 'publisher', 1n);
  const reporter = makeDispatchErrorReporter();
  Object.assign(stateful, {
    dispatchErrors: reporter,
    dispatchErrorMeshName: 'play'
  });
  const runtimeOptions = {
    detachedTaskRunner: detachedTaskRunner,
    registration: framework.createFrameworkRegistration({}),
    backendAdapterFactory: {},
    context: {},
    dispatchErrors: reporter,
    errorSink: { reportRuntimeTaskException() { assert.fail('unexpected runtime task error'); } }
  };
  const runtime = await createPublisherRuntime('play', {
    publishAsync(channelName, topic) {
      return stateful.publishLogicalMulticast(channelName, topic, {
        packetName: 'ProfileChanged',
        contentType: 'application/json',
        payload: Buffer.from('{"sequence":1}')
      });
    }
  }, runtimeOptions);

  const result = await runtime.publish('play', 'events', 'score', 'ProfileChanged', {
    sequence: 1
  });
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(result.status, 'submitted');
  await observeTelemetry();
  assert.equal(telemetryRecords.length, 1, 'expected one emitted dispatch-error record');
  const attributes = telemetryRecords.at(-1).attributes;
  assert.equal(attributes.event_id, 'zlink.dispatch_error');
  assert.equal(attributes.surface, 'spot');
  assert.equal(attributes.message_kind, 'send');
  assert.equal(attributes.outcome, 'failed');
  assert.equal(attributes.action, 'drop');
  assert.equal(attributes.reason, 'stale_target');
  assert.equal(attributes.target_rid, 'peer-gone');
  assert.equal(attributes.topic, 'score');
  assert.equal(attributes.channel_name, 'events');
  assert.equal(attributes.mesh_name, 'play');
  assert.equal(attributes.phase, undefined);
  assert.equal(attributes.source_rid, undefined);
  assert.equal(attributes.packet_name, undefined);
  assert.equal(attributes.error_type, undefined);
  assert.equal(attributes.error_message, undefined);
});

test('channel one-way flow records queue admission, handler start, and terminal completion in order', async () => {
  const phases = [];
  const parts = channelEnvelope
    .encodeChannelEnvelopeParts(
      3,
      'api',
      'Push',
      { value: 1 },
      undefined,
      undefined,
      undefined,
      undefined,
      false
    )
    .map((part) => (typeof part.data === 'function' ? part : bindingMessage(part)));
  const pipeline = new ZLinkChannelDispatchPipeline({
    channelName: 'api',
    surface: 'channel',
    dispatchErrors: {
      flow: {
        flowCreationEnabled() {
          return false;
        },
        begin() {
          return {
            trace(event) {
              phases.push(event.outcome);
            }
          };
        }
      },
      report(error) {
        assert.fail(`unexpected dispatch error: ${error.reason}`);
      }
    }
  });
  await pipeline.dispatchOneWay({
    fields: { messageKind: 'send', packetName: 'Push' },
    envelope: channelEnvelope.decodeChannelEnvelope(parts),
    handler: { handle() {} },
    context: {}
  });
  channelEnvelope.closeMessages(parts);
  assert.deepEqual(phases, ['received', 'admitted', 'dispatched', 'completed']);
});

test('MFLOW-EXT flow sampling keeps or drops every event in one flow together', async () => {
  const { tracer } = makeTracer(diagnostics('normal', { sampleRate: 0.5 }));
  const flow = {
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound'
  };

  tracer.trace({ ...receivedEvent(), ...flow });
  tracer.trace({
    ...receivedEvent(),
    ...flow,
    outcome: ZLinkMessageFlowOutcome.Dispatched
  });
  await observeTelemetry();
  assert.ok(
    telemetryRecords.length === 0 || telemetryRecords.length === 2,
    `sampled ${telemetryRecords.length} of 2 events`
  );
});

test('MFLOW-EXT outbound flow scope is call-scoped and keeps one flow inside it', async () => {
  await new Promise((resolve, reject) => {
    setImmediate(async () => {
      try {
        // Spec 27 §4/§6: a top-level outbound installs its flow only for the
        // duration of the call. Inside the scope every read observes the
        // same flow, including across async continuations.
        let first;
        let second;
        await flowContext.runWithOutboundFlow(true, async () => {
          first = flowContext.currentOrCreateFlow();
          await Promise.resolve();
          second = flowContext.currentOrCreateFlow();
        });
        assert.equal(second.flowId, first.flowId);
        assert.equal(second.flowOrigin, first.flowOrigin);
        // After the call the ambient application context is clean: the flow
        // must not leak into unrelated work (the former enterWith install).
        assert.equal(flowContext.currentFlowContext(), undefined);
        const unrelated = flowContext.currentOrCreateFlow();
        assert.notEqual(unrelated.flowId, first.flowId);
        resolve();
      } catch (error) {
        reject(error);
      }
    });
  });
});

test('MFLOW-EXT channel wire and outbound trace use the same created flow', async () => {
  await new Promise((resolve, reject) => {
    setImmediate(async () => {
      let parts;
      try {
        // The outbound entry points wrap encode + trace in one call-scoped
        // flow (runWithOutboundFlow); wire fields and the source-side trace
        // must agree without installing anything into the caller's context.
        let header;
        flowContext.runWithOutboundFlow(true, () => {
          parts = channelEnvelope.encodeChannelEnvelopeParts(1, 'api', 'EchoRequest', {
            value: 'ping'
          });
          header = decodeProtobufChannelHeader(Buffer.from(parts[0]));
          const { tracer } = makeTracer(diagnostics('normal'));
          tracer.trace(receivedEvent());
        });
        await observeTelemetry();
        assert.equal(telemetryRecords[0].attributes.flow_id, header.flowId);
        assert.equal(header.flowOrigin, 3);
        // Spec 27 §3 value set: telemetry emits lowercase origins in every
        // language even though the wire enum stays numeric.
        assert.equal(telemetryRecords[0].attributes.flow_origin, 'application');
        // The scope did not leak into the caller's ambient context.
        assert.equal(flowContext.currentFlowContext(), undefined);
        resolve();
      } catch (error) {
        reject(error);
      } finally {
        if (parts !== undefined) channelEnvelope.closeMessages(parts);
      }
    });
  });
});

test('MFLOW-EXT Off host does not create channel or stream flow fields', async () => {
  await new Promise((resolve, reject) => {
    setImmediate(() => {
      const channelParts = channelEnvelope.encodeChannelEnvelopeParts(
        1,
        'api',
        'EchoRequest',
        { value: 'ping' },
        undefined,
        undefined,
        undefined,
        undefined,
        false
      );
      try {
        const channelHeader = decodeProtobufChannelHeader(Buffer.from(channelParts[0]));
        assert.equal(channelHeader.flowId, undefined);
        assert.equal(channelHeader.flowOrigin, undefined);

        let streamFrame;
        const factory = new ZLinkStreamFrameMessageFactory({
          flowCreationEnabled: () => false,
          messageFactory: {
            createTextMessage() {
              throw new Error('binary frame expected');
            },
            createBinaryMessage(payload) {
              streamFrame = payload;
              return {};
            }
          }
        });
        factory.createJsonFrameMessage(
          streamProtocol.ZLinkStreamMessageKind.Send,
          'Push',
          new Map(),
          false,
          undefined,
          { value: 'push' }
        );
        const streamHeader = streamProtocol.decodeStreamFrame(streamFrame).header;
        assert.equal(streamHeader.flowId, undefined);
        assert.equal(streamHeader.flowOrigin, undefined);
        resolve();
      } catch (error) {
        reject(error);
      } finally {
        channelEnvelope.closeMessages(channelParts);
      }
    });
  });
});

test('MFLOW-EXT Off host suppresses an inbound ambient flow on outbound wire', () => {
  const inbound = {
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound'
  };
  flowContext.runWithFlow(inbound, () => {
    const parts = channelEnvelope.encodeChannelEnvelopeParts(
      1,
      'api',
      'EchoRequest',
      { value: 'ping' },
      undefined,
      undefined,
      undefined,
      undefined,
      false
    );
    try {
      const header = decodeProtobufChannelHeader(Buffer.from(parts[0]));
      assert.equal(header.flowId, undefined);
      assert.equal(header.flowOrigin, undefined);
    } finally {
      channelEnvelope.closeMessages(parts);
    }
  });
});

test('MFLOW-EXT spec 27 \u00a74 Off decode neither validates nor keeps inbound channel flow fields', async () => {
  await new Promise((resolve, reject) => {
    setImmediate(() => {
      const parts = channelEnvelope.encodeChannelEnvelopeParts(1, 'api', 'EchoRequest', {
        value: 'ping'
      });
      try {
        const onHeader = decodeProtobufChannelHeader(Buffer.from(parts[0]));
        assert.equal(typeof onHeader.flowId, 'string');

        // Off strips the flow pair from the decoded header, so replies and
        // forwarded messages built from it carry no flow fields.
        const offEnvelope = channelEnvelope.decodeChannelEnvelope(
          [{ data: () => Buffer.from(parts[0]) }, { data: () => Buffer.from(parts[1]) }],
          undefined,
          false
        );
        assert.equal(offEnvelope.header.flowId, undefined);
        assert.equal(offEnvelope.header.flowOrigin, undefined);
        assert.equal(offEnvelope.header.correlationId, onHeader.correlationId);

        const replyParts = channelEnvelope.encodeChannelReplyParts(offEnvelope.header, {
          ok: true
        });
        const replyHeader = decodeProtobufChannelHeader(Buffer.from(replyParts[0]));
        assert.equal(replyHeader.flowId, undefined);
        assert.equal(replyHeader.flowOrigin, undefined);
        assert.equal(replyHeader.correlationId, onHeader.correlationId);
        channelEnvelope.closeMessages(replyParts);

        // Off skips flow validation entirely: a malformed flowId no longer
        // rejects the envelope (spec 27 \u00a74), while an enabled decode still does.
        const malformed = decodeProtobufChannelHeader(Buffer.from(parts[0]));
        malformed.flowId = 'not-a-uuid';
        const malformedParts = [
          { data: () => encodeChannelHeader(malformed) },
          { data: () => Buffer.from(parts[1]) }
        ];
        const decodedOff = channelEnvelope.decodeChannelEnvelope(malformedParts, undefined, false);
        assert.equal(decodedOff.header.flowId, undefined);
        assert.throws(
          () => channelEnvelope.decodeChannelEnvelope(malformedParts, undefined, true),
          /UUIDv7/
        );
        resolve();
      } catch (error) {
        reject(error);
      } finally {
        channelEnvelope.closeMessages(parts);
      }
    });
  });
});

test('MFLOW-EXT spec 27 \u00a74 Off stream reply preserves correlation but not flow fields', () => {
  const requestHeader = {
    kind: streamProtocol.ZLinkStreamMessageKind.Request,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 7n,
    name: 'EchoRequest',
    metadata: new Map(),
    correlationId: 'corr-1',
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound'
  };

  let offFrame;
  const offFactory = new ZLinkStreamFrameMessageFactory({
    flowCreationEnabled: () => false,
    messageFactory: {
      createTextMessage() {
        throw new Error('binary frame expected');
      },
      createBinaryMessage(payload) {
        offFrame = payload;
        return {};
      }
    }
  });
  offFactory.createJsonReplyFrameMessage(
    requestHeader,
    streamProtocol.ZLinkStreamMessageKind.Response,
    new Map(),
    false,
    { ok: true }
  );
  const offHeader = streamProtocol.decodeStreamHeader(
    streamProtocol.decodeStreamFrame(offFrame).header
  );
  assert.equal(offHeader.correlationId, 'corr-1');
  assert.equal(offHeader.flowId, undefined);
  assert.equal(offHeader.flowOrigin, undefined);

  let onFrame;
  const onFactory = new ZLinkStreamFrameMessageFactory({
    flowCreationEnabled: () => true,
    messageFactory: {
      createTextMessage() {
        throw new Error('binary frame expected');
      },
      createBinaryMessage(payload) {
        onFrame = payload;
        return {};
      }
    }
  });
  onFactory.createJsonReplyFrameMessage(
    requestHeader,
    streamProtocol.ZLinkStreamMessageKind.Response,
    new Map(),
    false,
    { ok: true }
  );
  const onHeader = streamProtocol.decodeStreamHeader(
    streamProtocol.decodeStreamFrame(onFrame).header
  );
  assert.equal(onHeader.flowId, requestHeader.flowId);
  assert.equal(onHeader.flowOrigin, 'Inbound');
});

test('MFLOW-EXT spec 27 \u00a74 Off stream decode skips and strips malformed flow fields', () => {
  const valid = streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Request,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 9n,
    name: 'EchoRequest',
    metadata: new Map(),
    correlationId: 'corr-9',
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound'
  });
  const malformed = Buffer.from(valid);
  malformed.fill(0x78, malformed.length - 37, malformed.length - 1);
  malformed[malformed.length - 1] = 0xff;

  assert.throws(() => streamProtocol.decodeStreamHeader(malformed, true), /flow id|flow origin/i);
  const decodedOff = streamProtocol.decodeStreamHeader(malformed, false);
  assert.equal(decodedOff.correlationId, 'corr-9');
  assert.equal(decodedOff.flowId, undefined);
  assert.equal(decodedOff.flowOrigin, undefined);
  assert.equal(decodedOff.flags & streamProtocol.ZLinkStreamHeaderFlags.HasFlowId, 0);
});

test('MFLOW-EXT absent disabled flow does not create an ambient context', () => {
  const absent = flowContext.createInboundFlow(undefined, undefined, false, undefined);
  assert.equal(absent, undefined);
  assert.equal(
    flowContext.createInboundFlow(
      '018f2b63-9d4a-7abc-8def-0123456789ab',
      'Inbound',
      false,
      undefined
    ),
    undefined,
    'Off must not read an inbound wire flow into async-local context'
  );
  flowContext.runWithFlow(absent, () => {
    assert.equal(flowContext.currentOrCreateFlow('Application', false), undefined);
  });
});

test('MFLOW-EXT explicit absent flow still suppresses a parent ambient context', () => {
  const inbound = {
    flowId: '018f2b63-9d4a-7abc-8def-0123456789ab',
    flowOrigin: 'Inbound'
  };
  flowContext.runWithFlow(inbound, () => {
    flowContext.runWithFlow(undefined, () => {
      assert.equal(flowContext.currentOrCreateFlow('Application', false), undefined);
    });
    assert.equal(flowContext.currentOrCreateFlow('Application', false), inbound);
  });
});

test('MFLOW-010 stream correlation_id round-trips byte-identically across framework and connector codecs', () => {
  const correlationId = '1a2b';
  const requestSeq = 7n;
  const name = 'EchoRequest';

  const connectorBytes = protocolCodecs.ZlinkStreamHeaderCodec.encode({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.None,
    requestSeq,
    name,
    metadata: connector.ZlinkStreamMetadataMap.empty,
    correlationId
  });

  const frameworkDecoded = streamProtocol.decodeStreamHeader(connectorBytes);
  assert.equal(frameworkDecoded.correlationId, correlationId);
  assert.equal(frameworkDecoded.requestSeq, requestSeq);
  assert.equal(frameworkDecoded.name, name);

  const frameworkBytes = streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Request,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    requestSeq,
    name,
    metadata: new Map(),
    correlationId
  });
  assert.deepEqual(Buffer.from(frameworkBytes), Buffer.from(connectorBytes));

  const connectorDecoded = protocolCodecs.ZlinkStreamHeaderCodec.decode(frameworkBytes);
  assert.equal(connectorDecoded.correlationId, correlationId);

  assert.notEqual(frameworkDecoded.flags & 0x08, 0, 'HasCorrelationId flag must be set');
});

test('MFLOW-010b correlation id survives alongside metadata (no offset overlap)', () => {
  const correlationId = 'deadbeef';
  const metadata = connector.ZlinkStreamMetadataMap.empty.withMany([
    ['tenant', 'acme'],
    ['trace', 'on']
  ]);

  const bytes = protocolCodecs.ZlinkStreamHeaderCodec.encode({
    kind: connector.ZlinkStreamMessageKind.Request,
    codec: connector.ZlinkStreamCodec.Json,
    flags: connector.ZlinkStreamHeaderFlags.None,
    requestSeq: 9n,
    name: 'WithMeta',
    metadata,
    correlationId
  });
  const roundTripped = protocolCodecs.ZlinkStreamHeaderCodec.decode(bytes);
  assert.equal(roundTripped.correlationId, correlationId);
  assert.equal(roundTripped.metadata.get('tenant'), 'acme');
  assert.equal(roundTripped.metadata.get('trace'), 'on');

  // framework codec decodes the metadata-bearing corr frame without losing either field.
  const frameworkDecoded = streamProtocol.decodeStreamHeader(bytes);
  assert.equal(frameworkDecoded.correlationId, correlationId);
  assert.equal(frameworkDecoded.metadata.get('tenant'), 'acme');
});

test('MFLOW-010c stream frame prefix and payload round-trip across framework and connector codecs', () => {
  const header = {
    kind: streamProtocol.ZLinkStreamMessageKind.Request,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    requestSeq: 11n,
    name: 'FullFrame',
    metadata: new Map([['trace', 'frame-1']]),
    correlationId: 'corr-frame'
  };
  const payload = Buffer.from(JSON.stringify({ ok: true }));

  const frameworkFrame = streamProtocol.encodeStreamFrame(header, payload);
  const connectorFrame = protocolCodecs.ZlinkStreamFrameCodec.decode(frameworkFrame);
  const connectorHeader = protocolCodecs.ZlinkStreamHeaderCodec.decode(connectorFrame.header);

  assert.equal(connectorHeader.name, 'FullFrame');
  assert.equal(connectorHeader.requestSeq, 11n);
  assert.equal(connectorHeader.metadata.get('trace'), 'frame-1');
  assert.equal(connectorHeader.correlationId, 'corr-frame');
  assert.deepEqual(Buffer.from(connectorFrame.payload), payload);
  assert.deepEqual(
    Buffer.from(
      protocolCodecs.ZlinkStreamFrameCodec.encode(connectorFrame.header, connectorFrame.payload)
    ),
    Buffer.from(frameworkFrame)
  );
});

test('MFLOW-010d framework and connector reject duplicate stream metadata keys', () => {
  const duplicateHeader = duplicateMetadataHeaderBytes();

  assert.throws(
    () => streamProtocol.decodeStreamHeader(duplicateHeader),
    /metadata key is duplicated/i
  );
  assert.throws(
    () => protocolCodecs.ZlinkStreamHeaderCodec.decode(duplicateHeader),
    /Duplicate metadata key/i
  );
});

test('MFLOW-011 control packets reject a correlation id', () => {
  assert.throws(() =>
    protocolCodecs.ZlinkStreamHeaderCodec.encode({
      kind: connector.ZlinkStreamMessageKind.Control,
      codec: connector.ZlinkStreamCodec.Raw,
      flags: connector.ZlinkStreamHeaderFlags.None,
      requestSeq: undefined,
      name: 'ctl',
      metadata: connector.ZlinkStreamMetadataMap.empty,
      correlationId: 'nope'
    })
  );
});

test('MFLOW-EXT-005/006 stream flow fields use mandatory marker and reject old or unknown formats', () => {
  const flowId = '018f2b63-9d4a-7abc-8def-0123456789ab';
  const encoded = streamProtocol.encodeStreamHeader({
    kind: streamProtocol.ZLinkStreamMessageKind.Send,
    codec: streamProtocol.ZLinkStreamCodec.Json,
    flags: streamProtocol.ZLinkStreamHeaderFlags.None,
    name: 'FlowEvent',
    metadata: new Map(),
    flowId,
    flowOrigin: 'Application'
  });
  assert.equal(encoded[0], 0xf2);
  assert.notEqual(encoded[3] & streamProtocol.ZLinkStreamHeaderFlags.HasFlowId, 0);
  const decoded = streamProtocol.decodeStreamHeader(encoded);
  assert.equal(decoded.flowId, flowId);
  assert.equal(decoded.flowOrigin, 'Application');
  assert.equal(protocolCodecs.ZlinkStreamHeaderCodec.decode(encoded).flowId, undefined);

  assert.throws(
    () => protocolCodecs.ZlinkStreamHeaderCodec.decode(encoded.subarray(1)),
    /format marker/i
  );
  const unknownFlag = Uint8Array.from(encoded);
  unknownFlag[3] |= 0x40;
  assert.throws(
    () => protocolCodecs.ZlinkStreamHeaderCodec.decode(unknownFlag),
    /unknown mandatory|unknown stream header flag/i
  );
});

function duplicateMetadataHeaderBytes() {
  const name = Buffer.from('DupMeta');
  const key = Buffer.from('trace');
  const first = Buffer.from('one');
  const second = Buffer.from('two');
  const metadataLength = 1 + 1 + key.length + 2 + first.length + 1 + key.length + 2 + second.length;
  const header = Buffer.alloc(4 + 8 + 1 + name.length + 2 + metadataLength);
  let offset = 0;
  header[offset++] = 0xf2;
  header[offset++] = connector.ZlinkStreamMessageKind.Request;
  header[offset++] = connector.ZlinkStreamCodec.Json;
  header[offset++] =
    connector.ZlinkStreamHeaderFlags.HasRequestSeq | connector.ZlinkStreamHeaderFlags.HasMetadata;
  header.writeBigUInt64BE(12n, offset);
  offset += 8;
  header[offset++] = name.length;
  name.copy(header, offset);
  offset += name.length;
  header.writeUInt16BE(metadataLength, offset);
  offset += 2;
  header[offset++] = 2;
  offset = writeMetadataEntry(header, offset, key, first);
  writeMetadataEntry(header, offset, key, second);
  return header;
}

function writeMetadataEntry(header, offset, key, value) {
  header[offset++] = key.length;
  key.copy(header, offset);
  offset += key.length;
  header.writeUInt16BE(value.length, offset);
  offset += 2;
  value.copy(header, offset);
  return offset + value.length;
}

function bindingMessage(payload) {
  const bytes = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
  return {
    data() {
      return bytes;
    },
    toBytes() {
      return bytes;
    },
    close() {}
  };
}

// ---------------------------------------------------------------------------
// Malformed channel envelope terminals (audit-r5 carryover): a malformed
// request receives a protocol error reply plus a
// zlink.dispatch_error(invalid_frame/reply_error) record; a malformed one-way
// frame is dropped with invalid_frame/drop (spec 26 §2.2/§3.1, spec 27 §7).
// ---------------------------------------------------------------------------

const {
  ZLinkChannelRequestDispatcher
} = require('../../packages/framework/dist/runtime/channels/channel-dispatchers');
const boundSessionWire = require('../../packages/framework/dist/runtime/actors/bound-session-wire');

function makeDispatchErrorReporter(mode = 'errors') {
  return new ZLinkDispatchErrorReporter({
    diagnostics: diagnostics(mode),
    liveMode: { mode },
    sourceMeshGeneration: 1n
  });
}

function malformedEnvelopeParts(headerFields) {
  const head = encodeChannelHeader({
    channelName: 'api',
    messageName: 'EchoRequest',
    contentType: 'application/json',
    metadata: {},
    ...headerFields
  });
  return channelRecord([head, '{}']).map(bindingMessage);
}

test('MFLOW-MAL malformed request envelope replies protocol error and records invalid_frame/reply_error', async () => {
  // Flow fields are validated only while message-flow tracing is on — Normal
  // and Detailed (04-flow-correlation.ko.md:68-69, :91).
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'api',
    dispatchErrors: makeDispatchErrorReporter('normal'),
    handlers: new Map()
  });
  const replies = [];
  const router = {
    allocateRecord: allocateRecordBuffer,
    reply() {
      const operation = {
        message(part) {
          replies.push(part);
          return operation;
        },
        submit() {}
      };
      return operation;
    }
  };

  await dispatcher.dispatch(
    {
      // flowId without flowOrigin is a protocol error (spec 27 §3).
      parts: malformedEnvelopeParts({
        kind: 1,
        correlationId: 'corr-malformed',
        flowId: '01890000-0000-7000-8000-000000000001'
      }),
      routingId: 'peer-1',
      replyToken: {},
      requestSeq: 9n
    },
    router
  );

  assert.equal(replies.length >= 1, true);
  const replyHeader = decodeProtobufChannelHeader(channelFields(replies)[0]);
  assert.equal(replyHeader.kind, 5);
  assert.equal(replyHeader.errorCode, 'protocol_error'); // ProtocolError
  assert.equal(replyHeader.correlationId, 'corr-malformed');

  await observeTelemetry();
  assert.equal(traceRecords.length, 1);
  const attributes = traceRecords[0].attributes;
  assert.equal(attributes.event_id, 'zlink.dispatch_error');
  assert.equal(attributes.reason, 'invalid_frame');
  assert.equal(attributes.action, 'reply_error');
  assert.equal(attributes.correlation_id, 'corr-malformed');
  // Spec 27 §7: an incomplete flow pair is not carried and no fresh flow id
  // is fabricated for the failure record.
  assert.equal(attributes.flow_id, undefined);
});

test('MFLOW-MAL malformed one-way envelope drops and records invalid_frame/drop', async () => {
  // Flow fields are validated only while message-flow tracing is on — Normal
  // and Detailed (04-flow-correlation.ko.md:68-69, :91).
  const dispatcher = new ZLinkChannelRequestDispatcher({
    channelName: 'api',
    dispatchErrors: makeDispatchErrorReporter('normal'),
    handlers: new Map()
  });
  let replied = false;
  const router = {
    allocateRecord: allocateRecordBuffer,
    reply() {
      replied = true;
      const operation = {
        message() {
          return operation;
        },
        submit() {}
      };
      return operation;
    }
  };

  await dispatcher.dispatch(
    {
      parts: malformedEnvelopeParts({
        kind: 3,
        correlationId: null,
        flowId: '01890000-0000-7000-8000-000000000001'
      }),
      routingId: 'peer-1',
      requestSeq: null
    },
    router
  );

  assert.equal(replied, false);
  await observeTelemetry();
  assert.equal(traceRecords.length, 1);
  const attributes = traceRecords[0].attributes;
  assert.equal(attributes.event_id, 'zlink.dispatch_error');
  assert.equal(attributes.reason, 'invalid_frame');
  assert.equal(attributes.action, 'drop');
});

test('MFLOW-WIRE relay JSON writes the spec lowercase flow_origin and decodes it back', () => {
  // Spec 27 §3: the wire spelling of flow_origin is lowercase; the
  // capitalized value is only the internal TypeScript union.
  const payload = boundSessionWire.encodeRemoteBoundSessionSendPayload({
    actorId: 'actor-1',
    frame: Buffer.from([0x01]),
    flowId: '01890000-0000-7000-8000-000000000001',
    flowOrigin: 'Application'
  });
  assert.equal(payload.flowOrigin, 'application');

  const decoded = boundSessionWire.decodeRemoteBoundSessionSendPayload(
    JSON.parse(JSON.stringify(payload))
  );
  assert.deepEqual(decoded.frame, Buffer.from([0x01]));
  assert.equal(decoded.flowOrigin, 'Application');
  assert.equal(decoded.flowId, '01890000-0000-7000-8000-000000000001');

  // The decoder accepts only the spec spelling (repo-internal wire, deployed
  // atomically): a legacy capitalized value is not readable as a flow origin.
  const legacy = JSON.parse(JSON.stringify(payload));
  legacy.flowOrigin = 'Application';
  assert.equal(boundSessionWire.decodeRemoteBoundSessionSendPayload(legacy).flowOrigin, undefined);
});
function physicalFlowRequest(work) {
 return function (...args) {
  const entry=args.at(-2),receiver=args.at(-1);
  void work.apply(this,args).then(value=>receiver.operationCompleted(entry.id,value),error=>receiver.operationFailed(entry.id,error));
  return entry.promise;
 };
}
