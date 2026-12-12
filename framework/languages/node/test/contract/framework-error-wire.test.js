const assert = require('node:assert/strict');
const { test } = require('node:test');

const { goldenPath } = require('../../scripts/wire-paths');
const { readFileSync } = require('node:fs');
const { ServiceWireFrameworkErrorCode: code, fromWireFailureCode, toWireFailureCode } =
  require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const framework = require('../../packages/framework/dist/internal');
const { encodeStatefulReply, decodeStatefulReply } =
  require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const { ServiceWireValidationError } =
  require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');

function decodeTerminal(terminal, failure) {
  return decodeStatefulReply([encodeStatefulReply(1n, terminal, failure)], 1n, 'nodeRequest');
}

test('Framework failure codes use the generated v2 values throughout the runtime', () => {
  const { canonical } = JSON.parse(readFileSync(goldenPath('service-decoder-fixtures-v2.json'), 'utf8'));
  const { values } = canonical.find(({ name }) => name === 'frameworkErrorCodes');
  for (const { name, number } of values) {
    assert.equal(code[name], number, name);
    assert.equal(fromWireFailureCode(number), number, name);
    assert.equal(toWireFailureCode(number), number, name);
    assert.equal(framework.internalFrameworkErrorKindFromWireFailureCode(number), name);
  }
  assert.equal(fromWireFailureCode(undefined), code.none);
  assert.equal(toWireFailureCode(code.none), undefined);
});

test('plain NotFound uses the C++ general and Actor Join wire representative', () => {
  const reply = framework.internalFrameworkWireReply(
    new framework.ZLinkFrameworkException(
      framework.ZLinkFrameworkErrorKind.NotFound,
      'missing target'
    )
  );
  assert.deepEqual(reply, { terminalResult: 102, failureCode: code.requestTargetNotFound });
  assert.equal(
    framework.wireReplyFailureException(reply.terminalResult, reply.failureCode, 'missing target')
      .kind,
    framework.ZLinkFrameworkErrorKind.NotFound
  );
  assert.equal(
    framework.internalFrameworkWireReply(
      framework.createInternalFrameworkException(
        framework.ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
        'missing actor route'
      )
    ).failureCode,
    code.actorRouteNotFound
  );
});

test('Unavailable errors round-trip through the generated wire schema', () => {
  for (const error of [
    framework.createInternalFrameworkException(
      framework.ZLinkFrameworkInternalErrorKind.ActorRouteUnavailable,
      'owner unavailable'
    ),
    new framework.ZLinkFrameworkException(
      framework.ZLinkFrameworkErrorKind.Unavailable,
      'join unavailable'
    )
  ]) {
    const reply = framework.internalFrameworkWireReply(error);
    assert.equal(decodeTerminal(reply.terminalResult, reply.failureCode).failureCode, reply.failureCode);
    assert.equal(
      framework.wireReplyFailureException(reply.terminalResult, reply.failureCode, error.message)
        .kind,
      error.kind
    );
  }
  assert.equal(framework.isCanonicalWireReplyTerminal(105, 42), false);
});

test('fine details retain their internal names and generic receive aliases', () => {
  const k = framework.ZLinkFrameworkInternalErrorKind;
  const detailedKinds = [
    k.ActorRouteNotFound,
    k.ActorCreateFailed,
    k.ActorAlreadyExists,
    k.ActorTypeMismatch,
    k.SpotCreateFailed,
    k.SpotRouteNotFound,
    k.SpotTypeMismatch,
    k.ActorSessionNotBound,
    k.HandlerNotFound,
    k.RouteHandlerNotFound,
    k.ActorDispatchHandlerNotFound,
    k.PayloadDecodeFailed,
    k.RouteNotConnected,
    k.RequestTargetNotFound,
    k.RequestRejected,
    k.RequestProtocolError,
    k.RequestFailed,
    k.WorkerQueueFull,
    k.WorkerTimedOut,
    k.WorkerFailed,
    k.ActorLocationStale,
    k.ActorCreateRejected,
    k.ObjectClientNotConfigured,
    k.MeshSelectionRequired,
    k.MeshNotFound,
    k.InvalidConfiguration,
    k.AlreadySubmitted,
    k.ActorGenerationStale,
    k.ActorMoving,
    k.DeadlineExceeded,
    k.PlacementCapacityExhausted,
    k.RoutingIdConflict,
    k.SpotGenerationStale,
    k.SpotMoving,
    k.RelocationDataLost,
    k.SpotIdConflict,
    k.RuntimeShutdown,
    k.RelocationDisabled,
    k.RelocationTargetUnavailable,
    k.RelocationFailed,
    k.InvalidOperation
  ];
  for (const kind of detailedKinds) {
    const error = framework.createInternalFrameworkException(kind, 'fine failure');
    assert.equal(framework.internalFrameworkErrorKind(error), kind);
  }
  const unavailable = framework.createInternalFrameworkException(k.ActorRouteUnavailable, 'route');
  assert.equal(framework.internalFrameworkErrorKind(unavailable), k.ActorRouteUnavailable);
  assert.equal(framework.internalFrameworkWireReply(unavailable).failureCode, code.routeNotConnected);
  assert.equal(framework.internalFrameworkErrorKindFromWireFailureCode(code.none), undefined);
  assert.equal(framework.internalFrameworkErrorKindFromWireFailureCode(999), undefined);
});

test('stateful wire replies preserve supported detail and mask unsupported detail', () => {
  const missing = framework.internalFrameworkWireReply(
    framework.createInternalFrameworkException(
      framework.ZLinkFrameworkInternalErrorKind.ActorRouteNotFound,
      'missing actor route'
    )
  );
  assert.deepEqual(missing, { terminalResult: 102, failureCode: code.actorRouteNotFound });

  const shutdown = framework.internalFrameworkWireReply(
    framework.createInternalFrameworkException(
      framework.ZLinkFrameworkInternalErrorKind.RuntimeShutdown,
      'runtime stopped'
    )
  );
  assert.deepEqual(shutdown, { terminalResult: 103, failureCode: code.none });
});

test('terminal-failure integrity predicate matches the schema exact pairs (round-14)', () => {
  // Success, boundary terminals without a failure code, and defined typed pairs.
  for (const [terminal, failure] of [
    [0, code.none],
    [108, code.none],
    [113, code.none],
    [101, code.none],
    [103, code.none],
    [102, code.handlerNotFound],
    [105, code.requestFailed],
    [106, code.workerQueueFull],
    [104, code.requestProtocolError],
    [107, code.spotGenerationStale],
    [107, code.spotMoving],
    [105, code.relocationDataLost]
  ]) {
    assert.equal(decodeTerminal(terminal, failure).failureCode, failure);
  }
  //  Invalid: mismatched typed pairs, typed terminal with none, boundary with
  //  a code, success with a code, reserved/unknown codes.
  for (const [terminal, failure] of [
    [104, code.actorAlreadyExists],
    [102, code.workerQueueFull],
    [102, code.requestFailed],
    [107, code.none],
    [108, code.spotCreateFailed],
    [0, code.actorAlreadyExists],
    [105, 1],
    [105, 99]
  ]) {
    assert.throws(() => decodeTerminal(terminal, failure), ServiceWireValidationError);
  }
});

test('v2 reply completion rejects non-canonical terminal/failure pairs', () => {
  const { encodeReplyHeader } = require('./helpers/route-mesh-wire');
  const legal = encodeReplyHeader(1n, 107, code.spotGenerationStale);
  assert.equal(decodeStatefulReply([legal], 1n, 'nodeRequest').failureCode, code.spotGenerationStale);
  for (const [terminal, failure] of [[104, code.actorAlreadyExists], [107, code.workerQueueFull]]) {
    assert.equal(framework.isCanonicalWireReplyTerminal(terminal, failure), false);
    const invalid = encodeReplyHeader(1n, terminal, failure);
    assert.throws(
      () => decodeStatefulReply([invalid], 1n, 'nodeRequest'),
      (error) => error instanceof ServiceWireValidationError && error.rule === 'terminal-failure-integrity'
    );
  }
});
test('every internal Framework error produces a canonical stateful wire reply', () => {
  for (const kind of Object.values(framework.ZLinkFrameworkInternalErrorKind)) {
    const error = framework.createInternalFrameworkException(kind, `injected ${kind}`);
    const reply = framework.internalFrameworkWireReply(error);
    assert.equal(
      framework.isCanonicalWireReplyTerminal(reply.terminalResult, reply.failureCode),
      true,
      `${kind} produced ${reply.terminalResult}/${reply.failureCode}`
    );
  }
});
