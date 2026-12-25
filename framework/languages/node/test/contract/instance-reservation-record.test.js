'use strict';
// Location runtime §3.4: every language reads and writes the same Instance Spot record. A
// reservation names no request, and a record of the earlier format is not read.
const assert = require('node:assert/strict');
const test = require('node:test');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist');
const {
  decodeServiceInstanceAuthorityPayload
} = require('../../packages/framework/dist/runtime/foundation/service-authority-payload-codec');
const {
  crc32c
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-runtime');
const { fixture } = require('./fixtures/instance-activation-host');

// The exact text that the Java repository stored for this Spot before and after its Ready commit.
const JAVA_RESERVATION_ID = 'a4791cc3-7554-4bee-8be8-d2cec77317d3';
const JAVA_CREATING =
  '{"recordVersion":1,"payload":"WkxBVQEAAAAAAFEBAgAdAwAaAQAXDFRlbmFudFdvcmtlcgl0ZW5hbnQ6NDIHb3' +
  'duZXItYQAAAAAAAAABBm1lc2gtYQZub2RlLWEAAAAAAAAAAQAAAAAAAAAAAACi17p4","objectGeneration":"1",' +
  '"authorityOwnerGeneration":"1","ownerId":"owner-a","ownerLeaseGeneration":"1","allocation":' +
  '{"state":"reserved","objectKind":"instanceSpot","stableType":"TenantWorker","descriptor":' +
  '{"meshName":"mesh-a","routingIdHex":"6e6f64652d61"},"descriptorLifecycleGeneration":"1",' +
  '"capacity":{"actors":0,"spots":1,"spotType":{"objectKind":"instanceSpot","stableType":' +
  '"TenantWorker","count":1}}},"pendingCreation":{"reservationId":' +
  `"${JAVA_RESERVATION_ID}"}}`;
const JAVA_READY =
  '{"recordVersion":1,"payload":"WkxBVQEAAAAAAFEAAgAdAwAaAgAXDFRlbmFudFdvcmtlcgl0ZW5hbnQ6NDIHb3' +
  'duZXItYQAAAAAAAAABBm1lc2gtYQZub2RlLWEAAAAAAAAAAQAAAAAAAAAAAAAKaTPE","objectGeneration":"1",' +
  '"authorityOwnerGeneration":"1","ownerId":"owner-a","ownerLeaseGeneration":"1","allocation":' +
  '{"state":"active","objectKind":"instanceSpot","stableType":"TenantWorker","descriptor":' +
  '{"meshName":"mesh-a","routingIdHex":"6e6f64652d61"},"descriptorLifecycleGeneration":"1",' +
  '"capacity":{"actors":0,"spots":1,"spotType":{"objectKind":"instanceSpot","stableType":' +
  '"TenantWorker","count":1}}},"pendingCreation":null}';

const SPOT = 'tenant:42';
const ROW = { value: `authority\0spot\0${SPOT}` };

async function tenantHost(t) {
  const f = await fixture(t, true, { meshName: 'mesh-a', stableTypes: ['TenantWorker'] });
  const host = await f.start('node-a', 'owner-a');
  return {
    f,
    host,
    async text() {
      const row = await f.rows.read(ROW);
      assert.equal(row.kind, 'found');
      return Buffer.from(row.value.bytes).toString('utf8');
    },
    async put(text) {
      const result = await f.rows.write({
        conditions: [],
        mutations: [{ kind: 'put', key: ROW, bytes: Buffer.from(text) }]
      });
      assert.equal(result.kind, 'applied');
    }
  };
}

test('the records of a Spot that is made or runs its first message are the text of Java', async (t) => {
  const { host, text } = await tenantHost(t);
  let creating;
  host.onFactory = async () => {
    creating = await text();
  };
  let running;
  await host.receive(host.record(SPOT), () => {
    running = text();
  });
  const { reservationId } = JSON.parse(creating).pendingCreation;
  assert.match(reservationId, /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/);
  assert.equal(creating.replace(reservationId, JAVA_RESERVATION_ID), JAVA_CREATING);
  // Node also marks a finished creation in this field, which Java does not write or read.
  const { terminal, ...ready } = JSON.parse(await running);
  assert.equal(terminal, 'committed');
  assert.equal(JSON.stringify(ready), JAVA_READY);
});

test('a record that Java wrote is read as it is', async (t) => {
  const { f, text: stored, put } = await tenantHost(t);
  const caller = await f.start('node-b', 'owner-b');
  for (const [text, state, allocation, pending] of [
    [JAVA_CREATING, 'coldActivating', 'reserved', { reservationId: JAVA_RESERVATION_ID }],
    [JAVA_READY, 'ready', 'active', undefined]
  ]) {
    await put(text);
    const record = await f.read(SPOT);
    assert.equal(record.kind, 'snapshot');
    assert.equal(record.allocation.state, allocation);
    assert.deepEqual(record.pendingCreation, pending);
    const { operationKind: _, ...authority } = decodeServiceInstanceAuthorityPayload(
      record.payload
    );
    assert.deepEqual(authority, {
      kind: 'instance_spot',
      state,
      stableType: 'TenantWorker',
      spotId: SPOT,
      ownerId: 'owner-a',
      ownerLeaseGeneration: 1n,
      ownerMeshName: 'mesh-a',
      ownerNodeRid: 'node-a',
      ownerNodeGeneration: 1n
    });
    // Its owner is live, so a message from another node leaves the Spot to it.
    await assert.rejects(caller.activate(SPOT), { kind: ZLinkFrameworkErrorKind.Unavailable });
    assert.equal(caller.factories, 0);
    assert.equal(await stored(), text);
  }
});

const withPending = (fields) => {
  const record = JSON.parse(JAVA_CREATING);
  Object.assign(record.pendingCreation, fields);
  return JSON.stringify(record);
};

/** The same Ready record with a non-empty last section, which named the stored first message. */
function withActivationRecovery() {
  const record = JSON.parse(JAVA_READY);
  const payload = Buffer.from(record.payload, 'base64');
  const section = Buffer.from('stored-first-message');
  const tail = Buffer.alloc(5);
  tail[0] = 1;
  tail.writeUInt32BE(section.length, 1);
  // The payload ends with an empty section (5 bytes) and its CRC-32C.
  const envelope = Buffer.concat([payload.subarray(0, -9), tail, section]);
  envelope.writeUInt32BE(payload.readUInt32BE(7) + section.length, 7);
  const crc = Buffer.alloc(4);
  crc.writeUInt32BE(crc32c(envelope));
  record.payload = Buffer.concat([envelope, crc]).toString('base64');
  return JSON.stringify(record);
}

for (const [name, text] of [
  ['a request reference', withPending({ requestContentReference: 'reference' })],
  ['a request hash', withPending({ requestSha256: 'AA==' })],
  ['a request size', withPending({ requestEncodedSize: '1' })],
  ['an unknown reservation field', withPending({ other: null })],
  ['a non-empty activation recovery section', withActivationRecovery()]
])
  test(`a record with ${name} is DataLost and creates nothing`, async (t) => {
    const { f, host, text: stored, put } = await tenantHost(t);
    await put(text);
    await assert.rejects(f.read(SPOT), { kind: ZLinkFrameworkErrorKind.DataLost });
    await assert.rejects(host.activate(SPOT), { kind: ZLinkFrameworkErrorKind.DataLost });
    assert.equal(host.factories, 0);
    assert.equal(await stored(), text);
  });
