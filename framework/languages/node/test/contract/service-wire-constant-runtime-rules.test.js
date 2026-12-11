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
