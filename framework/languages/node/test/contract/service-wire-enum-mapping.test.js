const assert = require('node:assert/strict');
const { test } = require('node:test');
const { RequestResult } = require('../../packages/framework/dist/runtime/backend/runtime-values');
const {
  internalFrameworkErrorKindFromWireFailureCode
} = require('../../packages/framework/dist/runtime/framework-errors-internal');
const { OperationKind } = require('../../packages/framework/dist/runtime/foundation/service-runtime-contracts');
const {
  operationKindToWire, projectRelocationSavedWork
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  zlauPhaseByWire
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-runtime');
const {
  fromWireFailureCode, fromWireTerminalResult, ServiceWireExactTerminalByFailureCode,
  ServiceWireFrameworkErrorCode, toWireFailureCode, toWireTerminalResult
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const {
  zlink: { framework: { service: { v1: protobuf } } }
} = require('../../packages/framework/dist/runtime/protocol/generated/service-wire-v1');
const { Zlau } = require('../../packages/framework/dist/runtime/protocol/generated/zlau-enums.generated');

function enumByName(values, prefix) {
  return Object.fromEntries(Object.entries(values)
    .filter(([name]) => name !== prefix + 'UNSPECIFIED')
    .map(([name, value]) => [name.slice(prefix.length).replaceAll('_', ''), value]));
}

function pairsByName(values) {
  return Object.entries(values).map(([name, value]) => [name.toUpperCase(), value]);
}

function assertBijection(pairs, expected) {
  const received = Object.fromEntries(pairs);
  assert.deepEqual(received, expected);
  assert.equal(pairs.length, Object.keys(expected).length);
  assert.equal(new Set(pairs.map(([, value]) => value)).size, pairs.length);
}

test('request terminal mapping covers every generated terminal in both directions', () => {
  const pairs = pairsByName(RequestResult).map(([name, result]) => [name, toWireTerminalResult(result)]);
  assertBijection(pairs, enumByName(protobuf.RequestTerminalResult, 'REQUEST_TERMINAL_RESULT_'));
  for (const result of Object.values(RequestResult)) {
    assert.equal(fromWireTerminalResult(toWireTerminalResult(result)), result);
  }
});

test('Framework failure mapping covers every generated failure in both directions', () => {
  const { none, ...codes } = ServiceWireFrameworkErrorCode;
  const expected = enumByName(protobuf.FrameworkErrorCode, 'FRAMEWORK_ERROR_CODE_');
  assertBijection(pairsByName(codes), expected);
  assert.deepEqual(
    Object.keys(ServiceWireExactTerminalByFailureCode).map(Number).sort(),
    Object.values(expected).sort()
  );
  for (const [name, code] of Object.entries(codes)) {
    assert.equal(toWireFailureCode(code), code);
    assert.equal(fromWireFailureCode(code), code);
    assert.equal(internalFrameworkErrorKindFromWireFailureCode(code), name);
  }
  assert.equal(none, protobuf.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED);
  assert.equal(toWireFailureCode(none), undefined);
  assert.equal(fromWireFailureCode(undefined), none);
  assert.equal(internalFrameworkErrorKindFromWireFailureCode(none), undefined);
});

test('saved-work operation mapping covers every generated operation in both directions', () => {
  const pairs = pairsByName(OperationKind).map(([name, operation]) => [name, operationKindToWire[operation]]);
  assertBijection(pairs, enumByName(protobuf.MeshOperationKind, 'MESH_OPERATION_KIND_'));
  assert.equal(Object.keys(operationKindToWire).length, pairs.length);
  for (const operation of Object.values(OperationKind)) {
    const projected = projectRelocationSavedWork({
      source: { case_1: {
        sourceNodeRid: Buffer.from('node'),
        sourceNodeGeneration: 1n,
        sourceOwnerId: 'owner',
        sourceOwnerLeaseGeneration: 1n
      } },
      body: { case_1: {} },
      operationKind: operationKindToWire[operation]
    }, Buffer.alloc(0), undefined);
    assert.equal(projected.operationKind, operation);
  }
});

test('relocation phase mapping covers every generated wire and durable phase', () => {
  const { none, ...phases } = Zlau.relocationPhase;
  const wireByName = enumByName(protobuf.RelocationPhase, 'RELOCATION_PHASE_');
  const pairs = pairsByName(phases).map(([name]) => [name, zlauPhaseByWire[wireByName[name]]]);
  assertBijection(pairs, Object.fromEntries(pairsByName(phases)));
  assert.deepEqual(Object.keys(wireByName).sort(), pairs.map(([name]) => name).sort());
  assert.deepEqual(Object.keys(zlauPhaseByWire).map(Number).sort(), Object.values(wireByName).sort());
  assert.ok(!Object.values(zlauPhaseByWire).includes(none));
});
