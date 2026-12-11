const assert = require('node:assert/strict');
const { test } = require('node:test');

const {
  SERVICE_RELOCATION_AUTHORITY_PHASE,
  ZLINK_ACTOR_CREATE_TERMINAL_RETENTION_MS,
  ZLINK_OWNER_LEASE_FENCING_MARGIN_MS,
  ZLINK_OWNER_LEASE_RENEW_INTERVAL_MS,
  ZLINK_OWNER_LEASE_RENEW_TIMEOUT_MS,
  ZLINK_OWNER_LEASE_TTL_MS,
  ZLINK_STREAM_ACTOR_BINDING_REPLACEMENT_CLOSE_DELAY_MS
} = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
const { RUNTIME_RULES } = require('../../packages/framework/dist/runtime/protocol/generated/service_wire_validator.generated');

test('service wire constants match their generated runtime rule tuples', () => {
  const ownerLeaseTiming = RUNTIME_RULES['owner-lease-timing-integrity'];
  assert.equal(ZLINK_OWNER_LEASE_RENEW_INTERVAL_MS, ownerLeaseTiming[1]);
  assert.equal(ZLINK_OWNER_LEASE_TTL_MS, ownerLeaseTiming[2]);
  assert.equal(ZLINK_OWNER_LEASE_RENEW_TIMEOUT_MS, ownerLeaseTiming[3]);
  assert.equal(ZLINK_OWNER_LEASE_FENCING_MARGIN_MS, ownerLeaseTiming[4]);

  const relocationPhases = RUNTIME_RULES['relocation-authority-phase-boundaries'].slice(1);
  for (const phase of relocationPhases) {
    assert.equal(SERVICE_RELOCATION_AUTHORITY_PHASE[phase], phase);
  }

  const actorCreateTerminal = RUNTIME_RULES['actor-create-terminal-operation-integrity'];
  assert.equal(ZLINK_ACTOR_CREATE_TERMINAL_RETENTION_MS, actorCreateTerminal[3]);

  const replacementClose = RUNTIME_RULES['callback-terminal-then-fixed-100ms-delay-then-framework-close'];
  assert.equal(ZLINK_STREAM_ACTOR_BINDING_REPLACEMENT_CLOSE_DELAY_MS, replacementClose[2]);
});

test('Node service codecs use generated command, admission and named durable values', () => {
  const { readFileSync } = require('node:fs');
  const { resolve } = require('node:path');
  const ts = require('typescript');
  const { COMMANDS } = require('../../packages/framework/dist/runtime/protocol/generated/service_wire_validator.generated');
  const { serviceWireCase } = require('../../packages/framework/dist/runtime/foundation/service-wire-constants');
  const commandNames = new Set(Object.values(COMMANDS).map(serviceWireCase));
  const literals = [];

  for (const file of ['service-stateful-wire-codec.ts', 'route-mesh-service-wire.ts', 'service-authority-payload-codec.ts']) {
    const path = resolve(__dirname, '../../packages/framework/src/runtime/foundation', file);
    const source = ts.createSourceFile(file, readFileSync(path, 'utf8'), ts.ScriptTarget.Latest, true);
    function check(node) {
      // Transport category is owned by RouteMesh; it is independent of the wire command schema.
      if (ts.isVariableDeclaration(node) && node.name.getText(source) === 'requiresRequest') return;
      if (ts.isStringLiteral(node) && commandNames.has(node.text)) {
        const parent = node.parent;
        const isEncoderArgument = ts.isCallExpression(parent) && parent.arguments[0] === node &&
          ['encodeServiceRecord', 'encodeCheckedRelocationHead'].includes(parent.expression.getText(source));
        const isCommandComparison = ts.isBinaryExpression(parent) && parent.right === node &&
          /^(?:name|command|\w+\.command)$/.test(parent.left.getText(source));
        if (isEncoderArgument || isCommandComparison) {
          literals.push(`${file}:${source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1} ${node.text}`);
        }
      }
      if (file === 'route-mesh-service-wire.ts' && ts.isPropertySignature(node) &&
          node.name.getText(source) === 'routeMesh') {
        literals.push(`${file}: use the generated ServiceAdmission type for routeMesh`);
      }
      if (file === 'service-authority-payload-codec.ts' && ts.isBinaryExpression(node) &&
          /^(?:operationKind|state|decoded\.operationKind)$/.test(node.left.getText(source)) &&
          ts.isNumericLiteral(node.right)) {
        literals.push(`${file}:${source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1} ${node.getText(source)}`);
      }
      ts.forEachChild(node, check);
    }
    check(source);
  }

  assert.deepEqual(literals, []);
});
