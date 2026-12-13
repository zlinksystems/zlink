const assert = require('node:assert/strict');
const test = require('node:test');
const wire = require('../dist');

const { ZlinkStreamMessageKind: Kind, ZlinkStreamCodec: Codec, ZlinkStreamHeaderFlags: Flags } = wire;

function send(extra = {}) {
  return {
    kind: Kind.Send,
    codec: Codec.Raw,
    flags: Flags.None,
    name: 'Move',
    metadata: new Map(),
    ...extra
  };
}

function unreliable(extra = {}) {
  return { ...send(), kind: Kind.Unreliable, channel: 7, bindingGeneration: 0, ...extra };
}

test('kind 6 header puts channel u8 and binding generation u16 right after flags', () => {
  const bytes = wire.encodeStreamWireHeader(unreliable({ channel: 0xab, bindingGeneration: 0x1234, actorSlot: 9, flags: 0 }));
  assert.deepEqual([...bytes.subarray(0, 7)], [0xf2, 6, Codec.Raw, Flags.HasActorSlot, 0xab, 0x12, 0x34]);
  const decoded = wire.decodeStreamWireHeader(bytes);
  assert.equal(decoded.kind, Kind.Unreliable);
  assert.equal(decoded.channel, 0xab);
  assert.equal(decoded.bindingGeneration, 0x1234);
  assert.equal(decoded.actorSlot, 9);
  assert.equal(decoded.name, 'Move');
});

test('kind 6 without an Actor slot carries generation 0', () => {
  const decoded = wire.decodeStreamWireHeader(wire.encodeStreamWireHeader(unreliable({ channel: 255 })));
  assert.equal(decoded.channel, 255);
  assert.equal(decoded.bindingGeneration, 0);
  assert.equal(decoded.actorSlot, undefined);
});

test('spec 32 §4.5: invalid kind 6 headers are decode errors and cannot be encoded', () => {
  const valid = wire.encodeStreamWireHeader(unreliable());
  // generation nonzero without a slot / zero with a slot
  assert.throws(() => wire.encodeStreamWireHeader(unreliable({ bindingGeneration: 1 })), /generation/);
  assert.throws(() => wire.encodeStreamWireHeader(unreliable({ actorSlot: 3 })), /generation/);
  const withGeneration = Uint8Array.from(valid);
  withGeneration[5] = 0;
  withGeneration[6] = 1;
  assert.throws(() => wire.decodeStreamWireHeader(withGeneration), /generation/);
  // request sequence and compression are not allowed
  assert.throws(() => wire.encodeStreamWireHeader(unreliable({ requestSeq: 1n })), /request sequence|compression/);
  assert.throws(
    () => wire.encodeStreamWireHeader(unreliable({ flags: Flags.PayloadCompressed })),
    /request sequence|compression/
  );
  for (const flag of [Flags.HasRequestSeq, Flags.PayloadCompressed]) {
    const flagged = Uint8Array.from(valid);
    flagged[3] |= flag;
    assert.throws(() => wire.decodeStreamWireHeader(flagged));
  }
  // channel range
  assert.throws(() => wire.encodeStreamWireHeader(unreliable({ channel: 256 })), /channel/);
  // truncated before the three fixed bytes
  assert.throws(() => wire.decodeStreamWireHeader(valid.subarray(0, 6)));
});

test('direct kind 6 encoding preserves slot and payload at the channel and generation bounds', () => {
  for (const [channel, bindingGeneration, actorSlot] of [[0, 0, undefined], [255, 65535, 4]]) {
    const payload = Uint8Array.from([1, 2, 3]);
    const frame = wire.encodeStreamWireFrame(
      wire.encodeStreamWireHeader(unreliable({ channel, bindingGeneration, actorSlot })),
      payload
    );
    const decoded = wire.decodeStreamWireFrame(frame);
    const header = wire.decodeStreamWireHeader(decoded.header);
    assert.deepEqual([header.kind, header.channel, header.bindingGeneration, header.actorSlot],
      [Kind.Unreliable, channel, bindingGeneration, actorSlot]);
    assert.deepEqual(decoded.payload, payload);
  }
});

test('kind 6 on a UDP connection is a decode error through the one codec rule', () => {
  assert.throws(() => wire.rejectStreamWireUnreliableOnDatagram(Kind.Unreliable), /UDP/);
  for (const kind of [Kind.Send, Kind.Request, Kind.Response, Kind.Error, Kind.Control]) {
    assert.doesNotThrow(() => wire.rejectStreamWireUnreliableOnDatagram(kind));
  }
});

test('actor generation control payload decodes and rejects slot 0 or generation 0', () => {
  const payload = wire.encodeStreamWireActorGenerationPayload(5, 7);
  assert.deepEqual(wire.decodeStreamWireActorGenerationPayload(payload), { slot: 5, generation: 7 });
  assert.throws(() => wire.decodeStreamWireActorGenerationPayload(Uint8Array.from([1, 0, 0, 0, 1])));
  assert.throws(() => wire.decodeStreamWireActorGenerationPayload(Uint8Array.from([1, 0, 1, 0, 0])));
  assert.throws(() => wire.decodeStreamWireActorGenerationPayload(Uint8Array.from([2, 0, 1, 0, 1])));
  assert.throws(() => wire.decodeStreamWireActorGenerationPayload(payload.subarray(1)));
});
