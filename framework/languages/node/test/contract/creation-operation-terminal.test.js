const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { test } = require('node:test');
const { goldenPath } = require('../../scripts/wire-paths');
const {
  decodeCreationOperationTerminal,
  encodeCreationOperationTerminal
} = require('../../packages/framework/dist/runtime/foundation/creation-operation-terminal-codec');
const terminal = JSON.parse(readFileSync(goldenPath('creation-operation-terminal-v2.json'), 'utf8'));
assert.ok(terminal.canonical.length > 0 && terminal.reject.length > 0);
for (const vector of terminal.canonical) {
  test(`creation-operation-terminal-v2 accepts and re-encodes ${vector.name}`, () => {
    const bytes = Buffer.from(vector.framesHex[0], 'hex');
    assert.deepEqual(encodeCreationOperationTerminal(decodeCreationOperationTerminal(bytes)), bytes);
  });
}
for (const vector of terminal.reject) {
  test(`creation-operation-terminal-v2 rejects ${vector.name} in the ${vector.layer}`, () => {
    const expectedName =
      vector.layer === 'validator' ? 'ServiceWireValidationError' : 'ServiceWireParseError';
    assert.throws(() => decodeCreationOperationTerminal(Buffer.from(vector.framesHex[0], 'hex')), {
      name: expectedName
    });
  });
}
