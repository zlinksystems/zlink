const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { performance } = require('node:perf_hooks');
const protobuf = require('protobufjs/minimal');
protobuf.util.Long = require('long');
protobuf.configure();
const proto = require('./.build/service_commands').zlink.experiment.service.v1;
const legacy = require('./.build/service_wire_codec.generated');
const values = require('./fixtures.cjs');

const commands = [
  ['hello', 1, legacy.encodeHelloCommand, legacy.decodeHelloCommand, proto.Hello],
  ['actorJoin', 28, legacy.encodeActorJoinCommand, legacy.decodeActorJoinCommand, proto.ActorJoin],
  ['relocationPrepare', 40, legacy.encodeRelocationPrepareCommand, legacy.decodeRelocationPrepareCommand,
    proto.RelocationPrepare],
];
const sets = ['small', 'large-id', 'long-text'];
const fixturePath = path.join(__dirname, '..', 'fixtures.tsv');
const args = process.argv.slice(2);
const verifyFixtures = args[0] !== '--write-fixtures';
const measure = args[0] === '--measure';
const order = process.env.WIRE_COMPARE_ORDER;
assert(order === undefined || order === 'legacy-first' || order === 'protobuf-first',
  'WIRE_COMPARE_ORDER must be legacy-first or protobuf-first');
const protobufFirst = order === 'protobuf-first';
const decodeMode = process.env.WIRE_DECODE_MODE || 'parse_validate';
assert(['parse', 'parse_validate'].includes(decodeMode), 'WIRE_DECODE_MODE must be parse or parse_validate');
const reuseMode = process.env.WIRE_REUSE || '0';
assert(['0', '1'].includes(reuseMode), 'WIRE_REUSE must be 0 or 1');
assert(args.length === 0 || (!verifyFixtures && args.length === 1) || (measure && args.length === 2),
  'usage: node node/harness.cjs [--write-fixtures | --measure iterations]');
const iterations = measure ? Number(args[1]) : 100;
assert(Number.isSafeInteger(iterations) && iterations >= 100);

function benchmark(label, encode, decode, value, encoded) {
  let sink;
  if (measure) {
    for (let i = 0; i < 100; i++) {
      encode(value);
      decode(encoded);
    }
  }
  const time = operation => {
    const start = performance.now();
    for (let i = 0; i < iterations; i++) sink = operation();
    const elapsed = (performance.now() - start) * 1000 / iterations;
    assert(sink);
    return elapsed;
  };
  const encodeUs = time(() => encode(value));
  const decodeUs = time(() => decode(encoded));
  if (measure) {
    console.log(label, 'encode', encodeUs.toFixed(3));
    console.log(label, 'decode', decodeUs.toFixed(3));
  }
}

const rows = [];
for (const [command, id, encodeLegacy, decodeLegacy, type] of commands) {
  for (const set of sets) {
    const [legacyFields, protobufFields] = values[command](set);
    const legacyValue = { command, flags: 0, ...legacyFields };
    const payload = legacyValue.payload;
    const overhead = payload ? 11 + Buffer.byteLength(payload.packetName) +
      Buffer.byteLength(payload.contentType) : 0;
    const context = {
      effectiveCompleteMessageBytes: 65536,
      effectiveCompleteMessageBytesMinusActualEnvelopeOverhead: 65536 - overhead,
    };
    const protobufValue = type.fromObject(protobufFields);
    const header = Buffer.from([0x5a, 0x4d, 1, id, 0]);
    const encodeProto = value => Buffer.concat([header, type.encode(value).finish()]);
    const decodeProto = frame => {
      assert(frame.subarray(0, 5).equals(header));
      return type.decode(frame.subarray(5));
    };
    const legacyFrames = encodeLegacy(legacyValue, context);
    const protoFrames = [encodeProto(protobufValue), ...legacyFrames.slice(1)];
    const protoFrame = protoFrames[0];
    const replacement = command === 'relocationPrepare' && process.env.WIRE_RELOCATION_DECODE;
    const prefix = set + ':';
    let decodeFrame = protoFrame;
    if (verifyFixtures && replacement && replacement.startsWith(prefix)) {
      const hex = replacement.slice(prefix.length);
      assert(/^(?:[0-9a-f]{2})+$/i.test(hex), 'WIRE_RELOCATION_DECODE requires a hex command frame');
      decodeFrame = Buffer.from(hex, 'hex');
      decodeProto(decodeFrame);
    }
    const reader = reuseMode === '1' ? protobuf.Reader.create(decodeFrame.subarray(5)) : null;
    const decodeVariant = reader
      ? (decodeMode === 'parse'
        ? () => { reader.pos = 0; return type.decode(reader); }
        : frame => { assert(frame.subarray(0, 5).equals(header)); reader.pos = 0; return type.decode(reader); })
      : (decodeMode === 'parse' ? frame => type.decode(frame.subarray(5)) : decodeProto);

    // Use a shared byte/Long representation so wrapper types and absent default
    // serialization do not affect the field-by-field assertions.
    const normalize = value => JSON.parse(JSON.stringify(value, (_, item) =>
      typeof item === 'bigint' ? item.toString() :
        item instanceof Uint8Array ? Array.from(item) : item));
    assert.deepEqual(normalize(decodeLegacy(legacyFrames, context)), normalize(legacyValue),
      `${command} ${set} legacy fields`);
    const protoObject = value => type.toObject(value, { defaults: true, longs: String, bytes: String });
    const expectedProtoFields = JSON.parse(JSON.stringify(protobufFields, (_, item) =>
      typeof item === 'bigint' ? item.toString() :
        item instanceof Uint8Array ? Buffer.from(item).toString('base64') : item));
    assert.partialDeepStrictEqual(protoObject(protobufValue), expectedProtoFields);
    assert.deepEqual(protoObject(decodeProto(protoFrame)), protoObject(protobufValue),
      `${command} ${set} protobuf fields`);
    const truncatedLegacy = legacyFrames.slice();
    truncatedLegacy[truncatedLegacy.length - 1] = truncatedLegacy.at(-1).subarray(0, -1);
    assert.throws(() => decodeLegacy(truncatedLegacy, context));
    assert.throws(() => decodeProto(protoFrame.subarray(0, -1)));
    assert.deepEqual(protoFrames.slice(1), legacyFrames.slice(1), `${command} ${set} opaque payload frames`);
    rows.push([command, set, legacyFrames.map(frame => Buffer.from(frame).toString('hex')).join(','),
      protoFrames.map(frame => Buffer.from(frame).toString('hex')).join(','), overhead].join('\t'));

    if (verifyFixtures) {
      const legacyRun = () => benchmark(`${command} ${set} legacy`, value => encodeLegacy(value, context),
        frames => decodeLegacy(frames, context), legacyValue, legacyFrames);
      const protobufRun = () => benchmark(`${command} ${set} protobuf`, encodeProto, decodeVariant, protobufValue, decodeFrame);
      if (protobufFirst) { protobufRun(); legacyRun(); }
      else { legacyRun(); protobufRun(); }
      console.log(command, set, legacyFrames.reduce((sum, frame) => sum + frame.length, 0), protoFrames.reduce((sum, frame) => sum + frame.length, 0));
    }
  }
}
const fixtures = rows.join('\n') + '\n';
if (verifyFixtures) {
  assert.equal(fixtures, fs.readFileSync(fixturePath, 'utf8'));
  console.log(`Node OK (${rows.length} cases, ${iterations} iterations per operation)`);
} else {
  fs.writeFileSync(fixturePath, fixtures);
}
