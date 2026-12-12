const assert = require('node:assert/strict');
const { resolve } = require('node:path');
const { goldenPath, wireDirectory } = require('../../../scripts/wire-paths');

const semantics = require(resolve(wireDirectory, '../conformance/framework-error-mapping-v1.json'));
const golden = require(goldenPath('service-decoder-fixtures-v2.json'));
const { values } = golden.canonical.find(({ name }) => name === 'frameworkErrorCodes');

const v2ByFixtureCode = new Map(values.map(({ legacyWireValue, number }) => [legacyWireValue, number]));

function v2Code(previousNumber) {
  if (previousNumber === 0) return 0;
  const value = v2ByFixtureCode.get(previousNumber);
  assert.notEqual(value, undefined, `The v2 golden lacks the failure for fixture code ${previousNumber}.`);
  return value;
}

module.exports = {
  v2Code,
  receive: semantics.receive.map((row) => ({ ...row, failureCode: v2Code(row.failureCode) })),
  send: semantics.send.map((row) => ({
    ...row,
    failureCode: v2Code(row.failureCode),
    ...(row.codeOnlyFailureCode === undefined ? {} : {
      codeOnlyFailureCode: v2Code(row.codeOnlyFailureCode)
    })
  }))
};
