'use strict';
const assert = require('node:assert/strict');
const test = require('node:test');
const {
  defaultWorkerMaxThreads
} = require('../../packages/framework/dist/contracts/Configuration/InternalDefaults');
const {
  normalizeWorkerOptions
} = require('../../packages/framework/dist/contracts/Configuration/RegistrationNormalizers');
const { resolveWorkerRuntimeOptions } = require('../../packages/framework/dist/runtime/workers');

test('CPU worker default reserves Core IO threads from available CPUs', () => {
  for (const [available, expected] of [
    [1, 2],
    [2, 2],
    [3, 2],
    [6, 2],
    [16, 12]
  ]) {
    assert.equal(defaultWorkerMaxThreads(available), expected);
  }
});

test('explicit CPU worker maximum takes precedence in registration and runtime', () => {
  assert.equal(normalizeWorkerOptions({ maxThreads: 7 }).maxThreads, 7);
  assert.equal(resolveWorkerRuntimeOptions({ maxThreads: 7 }).maxThreads, 7);
});
