const assert = require('node:assert/strict');
const test = require('node:test');
const api = require('../dist');
const {
  platformEndpointOutcome,
  streamEndpointCases
} = require('../../../test/support/stream-endpoint-cases');

const messages = {
  empty: 'Endpoint must not be empty.',
  invalid: 'Endpoint is invalid.',
  unsupported: 'The TypeScript Stream Connector supports only ws:// and wss:// endpoints.'
};

function connectorOutcome(endpoint) {
  try {
    const connector = api.zlinkStreamConnectorFactory.create({ endpoint });
    assert.equal(connector.options.endpoint, endpoint);
    return connector.options.transport === api.ZlinkStreamTransport.WebSocket ? 'ws' : 'wss';
  } catch (error) {
    assert.ok(error instanceof api.ZlinkStreamException, String(error));
    assert.equal(error.error.code, api.ZlinkStreamErrorCode.ConfigurationError);
    const outcome = Object.keys(messages).find((key) => messages[key] === error.error.message);
    assert.equal(error.error.cause instanceof TypeError, outcome === 'invalid');
    return outcome;
  }
}

function describe(endpoint) {
  return JSON.stringify(endpoint).replace(/[^\x20-\x7e]/g, (unit) => {
    return `\\u${unit.charCodeAt(0).toString(16).padStart(4, '0')}`;
  });
}

test('each endpoint shape has its fixed outcome', () => {
  const differences = streamEndpointCases
    .map(({ endpoint, outcome }) => ({ endpoint, outcome, actual: connectorOutcome(endpoint) }))
    .filter(({ outcome, actual }) => outcome !== actual)
    .map(({ endpoint, outcome, actual }) => `${describe(endpoint)}: ${actual}, not ${outcome}`);
  assert.deepEqual(differences, []);
});

test('a malformed ASCII xn-- host is accepted, as Chromium accepts it', () => {
  for (const host of ['xn--', 'xn---', 'xn--a', 'XN--ASCII-', 'a.xn--99999999']) {
    assert.equal(connectorOutcome(`ws://${host}`), 'ws', host);
  }
});

test('the fixed outcomes are those of the platform URL', () => {
  const differences = streamEndpointCases
    .map(({ endpoint, outcome }) => ({
      endpoint,
      outcome,
      actual: platformEndpointOutcome(endpoint)
    }))
    .filter(({ outcome, actual }) => outcome !== actual)
    .map(({ endpoint, outcome, actual }) => `${describe(endpoint)}: ${actual}, not ${outcome}`);
  assert.deepEqual(differences, []);
});

test('random ASCII endpoints have the outcome of the platform URL', () => {
  const fragments = [
    ...['ws:', 'wss:', 'WS:', 'http:', 'tcp:', 'file:', '//', '/', '\\', ':', '@', '?', '#', '.'],
    ...['[', ']', '::', '%', '%41', '%2e', '%00', ' ', '\t', '\u0000', '\u007f', '^', '|', '-'],
    ...['a', 'F', 'g', 'host', '0', '1', '08', '0x', '0xff', '255', '256', '65535', '65536'],
    ...['1.2.3.4', '[::1]', '::1.2.3.4', '1:2:3:4:5:6:7', '+', '~']
  ];
  let state = 0x2f6e2b1;
  const random = (limit) => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return Math.floor((state / 2 ** 32) * limit);
  };
  const differences = [];
  for (let round = 0; round < 100_000; round += 1) {
    let endpoint = random(4) === 0 ? '' : ['ws://', 'wss://', 'tcp://', 'file://'][random(4)];
    for (let count = random(7); count >= 0; count -= 1)
      endpoint += fragments[random(fragments.length)];
    const expected = platformEndpointOutcome(endpoint);
    const actual = connectorOutcome(endpoint);
    if (actual !== expected) differences.push(`${describe(endpoint)}: ${actual}, not ${expected}`);
  }
  assert.deepEqual(differences.slice(0, 20), []);
});
