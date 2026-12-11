const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { context, legacy, proto } = require('./wire.cjs');

const stage = require('../../node/fixtures.cjs');
const stageRows = fs.readFileSync(path.join(__dirname, '../../fixtures.tsv'), 'utf8').trim().split('\n');
const golden = require('../../../../framework/runtime/wire/generated/fixtures/index.json');
const send = golden.operationCases.find(row => row.name === "boundary-flag-constraint-accept");
const sendValue = legacy.decodeActorSendCommand(send.framesHex.map(hex => Buffer.from(hex, 'hex')), context);
const reply = { correlation: 3n, terminalResult: 'ok', failureCode: 'none',
  tail: { terminalResult: 'ok', originalOperationKind: 'actorRequest' } };
const rows = [];
const flatActor = ({ actor, ...fence }) => ({
  actorId: actor.actorId, actorObjectGeneration: actor.objectGeneration.toString(), ...fence
});
const payload = size => ({ ...sendValue.payload, payload: Buffer.alloc(size, 0x7f) });
const cap = name => name[0].toUpperCase() + name.slice(1);
// Pass 5 (O-17): the head carries a payload_descriptor (packet name, content type) and the payload frame is the raw
// application bytes. Both come from the today envelope frame (last frame) so that today and pass 5 move the same bytes.
function row(command, variant, today, pass, peer) {
  const frames = legacy['encode' + cap(command) + 'Command']({ command, flags: 0, ...today }, context);
  const envelope = frames.length > 1 ? legacy.decodeApplicationPayloadEnvelopeV1(frames.at(-1), context) : undefined;
  if (envelope) pass = { ...pass, payloadDescriptor: { packetName: envelope.packetName, contentType: envelope.contentType } };
  const head = proto.ServiceRecord.encode(proto.ServiceRecord.fromObject({ [command]: pass })).finish();
  rows.push([command, variant, frames.map(frame => Buffer.from(frame).toString('hex')).join(','),
    Buffer.from(head).toString('hex'), Buffer.from(peer.rid).toString('hex'), peer.generation,
    envelope ? Buffer.from(envelope.payload).toString('hex') : '-']);
  return frames;
}
for (const size of [64, 1024]) {
  const today = { ...sendValue, payload: payload(size) };
  const pass = { operation: today.operation, messageFollowHopCount: today.messageFollowHopCount,
    sourceActor: { actorId: '' }, targetActor: flatActor(today.targetActor) };
  const peer = { rid: today.targetActor.targetNodeRid, generation: today.targetActor.targetNodeGeneration };
  row('actorSend', size, today, pass, peer);
  delete today.command;
  row('actorRequest', size, { ...today, correlation: reply.correlation },
    { ...pass, correlation: reply.correlation }, peer);
}
row('reply', 64, { ...reply, payload: payload(64) },
  { correlation: reply.correlation, terminalResult: 1, failureCode: 1, tail: { otherwiseCase: {} } },
  { rid: Uint8Array.of(110), generation: 1 });
for (const command of ['actorJoin', 'relocationPrepare']) {
  for (const variant of ['small', 'large-id']) {
    const [today, pass] = stage[command](variant);
    if (command === 'relocationPrepare' && variant === 'large-id') {
      const { spot, expectedAuthorityOwnerGeneration } = pass.object.case_2;
      pass.object.case_2 = { spotId: spot.spotId, spotObjectGeneration: spot.objectGeneration,
        expectedAuthorityOwnerGeneration };
    }
    const peer = command === 'actorJoin'
      ? { rid: today.actor.targetNodeRid, generation: today.actor.targetNodeGeneration }
      : { rid: today.sourceNodeRid, generation: today.sourceNodeGeneration };
    const frames = row(command, variant, today, pass, peer);
    assert.equal(frames.map(frame => Buffer.from(frame).toString('hex')).join(','),
      stageRows.find(line => line.startsWith(command + '\t' + variant + '\t')).split('\t')[2]);
  }
}
const output = rows.map(fields => fields.join('\t')).join('\n') + '\n';
const fixture = path.join(__dirname, '../fixtures.tsv');
if (process.argv[2] === '--write') fs.writeFileSync(fixture, output);
else assert.equal(fs.readFileSync(fixture, 'utf8'), output);
