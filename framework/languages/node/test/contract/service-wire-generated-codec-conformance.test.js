const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { after, test } = require('node:test');
const { Writer } = require('protobufjs/minimal');

const nodeRoot = path.resolve(__dirname, '../..');
const { wireDirectory: protocolRoot } = require('../../scripts/wire-paths');
const outputDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'zlink-service-wire-ts-'));
const compiler = path.join(nodeRoot, 'node_modules/typescript/bin/tsc');
execFileSync(
  process.execPath,
  [
    compiler,
    path.join(protocolRoot, 'generated/node/service_wire_codec.generated.ts'),
    '--target',
    'ES2022',
    '--module',
    'commonjs',
    '--moduleResolution',
    'node',
    '--skipLibCheck',
    '--outDir',
    outputDirectory
  ],
  { cwd: nodeRoot, stdio: 'inherit' }
);

const codec = require(path.join(outputDirectory, 'service_wire_codec.generated.js'));
const pilot = require('../../packages/framework/dist/runtime/protocol/service_wire_pilot_codec.generated');
const {
  decodeStatefulHeader,
  encodeBoundSessionSendHeader
} = require('../../packages/framework/dist/runtime/foundation/service-stateful-wire-codec');
const {
  decodeCanonicalAuthorityPayload,
  encodeCanonicalAuthorityPayload
} = require('../../packages/framework/dist/runtime/actors/actor-authority-payload-codec');
const {
  decodeInstanceActivationRecoveryEnvelope,
  encodeInstanceActivationRecoveryEnvelope
} = require('../../packages/framework/dist/runtime/foundation/service-instance-activation-recovery-codec');
const catalog = JSON.parse(
  fs.readFileSync(path.join(protocolRoot, 'generated/fixtures/index.json'), 'utf8')
);
const context = {
  effectiveCompleteMessageBytes: 4294967295,
  effectiveCompleteMessageBytesMinusActualEnvelopeOverhead: 4294966774
};

after(() => fs.rmSync(outputDirectory, { recursive: true, force: true }));

test('generated service-wire integers preserve big-endian boundaries and reject overflow', () => {
  const scalars = [
    [
      'U8',
      [
        [0, '00'],
        [1, '01'],
        [128, '80'],
        [255, 'ff']
      ],
      256
    ],
    [
      'U16',
      [
        [0, '0000'],
        [1, '0001'],
        [32768, '8000'],
        [65535, 'ffff']
      ],
      65536
    ],
    [
      'U32',
      [
        [0, '00000000'],
        [1, '00000001'],
        [0x80000000, '80000000'],
        [0xffffffff, 'ffffffff']
      ],
      0x100000000
    ],
    [
      'U64',
      [
        [0n, '0000000000000000'],
        [1n, '0000000000000001'],
        [0x8000000000000000n, '8000000000000000'],
        [0x89abcdef01234567n, '89abcdef01234567'],
        [0xffffffffffffffffn, 'ffffffffffffffff']
      ],
      0x10000000000000000n
    ],
    [
      'ApplicationVersion',
      [
        [0n, '0000000000000000'],
        [1n, '0000000000000001'],
        [0x7fffffffffffffffn, '7fffffffffffffff']
      ],
      0x8000000000000000n
    ]
  ];
  for (const [name, valid, overflow] of scalars) {
    const encode = codec[`encode${name}`];
    const decode = codec[`decode${name}`];
    for (const [value, hex] of valid) {
      assert.equal(Buffer.from(encode(value, context)).toString('hex'), hex, name);
      const padded = Buffer.from(`aa${hex}bb`, 'hex');
      const view = padded.subarray(1, -1);
      assert.equal(decode(view, context), value, name);
      assert.throws(() => decode(view.subarray(0, -1), context), /truncated service-wire value/);
    }
    assert.throws(() => encode(overflow, context), { name: 'ServiceWireProtocolError' });
  }

  const highBit = Buffer.from('8000000000000000', 'hex');
  assert.throws(
    () => codec.decodeApplicationVersion(highBit, context),
    /application-version range/
  );
  assert.throws(() => codec.encodeApplicationVersion(-1n, context), /application-version range/);
  assert.throws(() => codec.decodeNonzeroU32(Buffer.alloc(4), context), /nonzero-u32 range/);
  assert.throws(() => codec.encodeU32(-1, context), /u32 range/);
  for (const invalid of [0.5, NaN, Infinity]) {
    assert.throws(() => codec.encodeU32(invalid, context), RangeError);
  }
  assert.deepEqual(codec.encodeU32('4294967295', context), codec.encodeU32(0xffffffff, context));
  assert.throws(() => codec.encodeBool8('invalid', context), TypeError);
  assert.throws(() => codec.decodeBool8(Uint8Array.of(2), context), /bool8 enum/);
});

test('streamBind rejection requires a nonempty message on encode and decode', () => {
  const bindContext = { ...context, originalOperationKind: 'streamBind' };
  const reply = {
    command: 'reply',
    flags: 0,
    correlation: 1n,
    terminalResult: 'rejected',
    failureCode: 'requestRejected',
    tail: {
      originalOperationKind: 'streamBind',
      terminalResult: 'rejected',
      rejectionMessage: 'already signed in'
    }
  };
  const frames = codec.encodeReplyCommand(reply, bindContext);
  assert.equal(
    codec.decodeReplyCommand(frames, bindContext).tail.rejectionMessage,
    reply.tail.rejectionMessage
  );
  assert.throws(() =>
    codec.encodeReplyCommand(
      { ...reply, tail: { ...reply.tail, rejectionMessage: '' } },
      bindContext
    )
  );
  const emptyMessageFrame = Buffer.from(frames[0]).subarray(0, 23);
  emptyMessageFrame.writeUInt16BE(0, 21);
  assert.throws(() => codec.decodeReplyCommand([emptyMessageFrame], bindContext));
});

function pointer(document, value) {
  return value
    .split('/')
    .slice(1)
    .reduce(
      (current, segment) => current[segment.replaceAll('~1', '/').replaceAll('~0', '~')],
      document
    );
}

function frameBytes(entry, fixture) {
  const hex = pointer(fixture, entry.pointers.framesHex ?? entry.pointers.hex);
  return (Array.isArray(hex) ? hex : [hex]).map((value) => Buffer.from(value, 'hex'));
}

const commands = new Map([
  [16, [codec.decodeNodeSendCommand, codec.encodeNodeSendCommand]],
  [20, [codec.decodeReplyCommand, codec.encodeReplyCommand]],
  [21, [codec.decodeSpotSendCommand, codec.encodeSpotSendCommand]],
  [22, [codec.decodeSpotRequestCommand, codec.encodeSpotRequestCommand]],
  [24, [codec.decodeActorSendCommand, codec.encodeActorSendCommand]],
  [25, [codec.decodeActorRequestCommand, codec.encodeActorRequestCommand]],
  [28, [codec.decodeActorJoinCommand, codec.encodeActorJoinCommand]],
  [36, [codec.decodeBoundSessionSendCommand, codec.encodeBoundSessionSendCommand]],
  [47, [codec.decodeUserSpotCreateCommand, codec.encodeUserSpotCreateCommand]],
  [48, [codec.decodeUserSpotCloseCommand, codec.encodeUserSpotCloseCommand]],
  [49, [codec.decodeActorCreateCommand, codec.encodeActorCreateCommand]]
]);
const commandOracles = new Map([
  [28, [pilot.decodeActorJoin28, pilot.encodeActorJoin28]],
  [
    47,
    [
      (frames) => pilot.decodeUserSpotCreate47(frames[0]),
      (value) => [pilot.encodeUserSpotCreate47(value)]
    ]
  ],
  [
    48,
    [
      (frames) => pilot.decodeUserSpotClose48(frames[0]),
      (value) => [pilot.encodeUserSpotClose48(value)]
    ]
  ],
  [
    49,
    [
      (frames) => pilot.decodeActorCreate49(frames[0]),
      (value) => [pilot.encodeActorCreate49(value)]
    ]
  ]
]);
const durable = new Map([
  [
    'authority-payload-v1',
    [codec.decodeAuthorityPayloadV1DurableFormat, codec.encodeAuthorityPayloadV1DurableFormat]
  ],
  [
    'instance-activation-recovery-v1',
    [
      codec.decodeInstanceActivationRecoveryV1DurableFormat,
      codec.encodeInstanceActivationRecoveryV1DurableFormat
    ]
  ],
  [
    'relocation-data-chunk-v1',
    [codec.decodeRelocationDataChunkV1DurableFormat, codec.encodeRelocationDataChunkV1DurableFormat]
  ],
  [
    'relocation-manifest-v1',
    [codec.decodeRelocationManifestV1DurableFormat, codec.encodeRelocationManifestV1DurableFormat]
  ]
]);
const typeCodecs = new Map([
  [
    'application-payload-bytes',
    [codec.decodeApplicationPayloadBytes, codec.encodeApplicationPayloadBytes]
  ],
  [
    'application-payload-envelope-v1',
    [codec.decodeApplicationPayloadEnvelopeV1, codec.encodeApplicationPayloadEnvelopeV1]
  ],
  ['descriptor-extension', [codec.decodeDescriptorExtension, codec.encodeDescriptorExtension]],
  ['text8', [codec.decodeText8, codec.encodeText8]]
]);

const boundSessionPayload = {
  packetName: 'test',
  contentType: 'application/json',
  payload: Buffer.from('{}')
};
const boundSessionPayloadFrame = Buffer.from(codec.encodeApplicationPayloadEnvelopeV1(
  boundSessionPayload,
  context
));

function assertBoundSessionSendFixture(entry, fixture, bytes, label) {
  const expected = pointer(fixture, entry.pointers.decoded);
  const frames = [...bytes, boundSessionPayloadFrame];
  const [decode, encode] = commands.get(36);
  const decoded = decode(frames, context);
  const value = {
    command: 'boundSessionSend',
    flags: Number(expected.flags),
    actor: {
      actor: {
        actorId: expected.actor.actor.actorId,
        objectGeneration: BigInt(expected.actor.actor.objectGeneration)
      },
      targetNodeRid: Buffer.from(expected.actor.targetNodeRid, 'hex'),
      targetNodeGeneration: BigInt(expected.actor.targetNodeGeneration),
      expectedAuthorityOwnerGeneration: BigInt(expected.actor.expectedAuthorityOwnerGeneration),
      expectedOwnerLeaseGeneration: BigInt(expected.actor.expectedOwnerLeaseGeneration)
    },
    expectedBindingGeneration: BigInt(expected.expectedBindingGeneration),
    ...(expected.channel === undefined ? {} : { channel: Number(expected.channel) }),
    payload: boundSessionPayload
  };
  assert.deepEqual({
    ...decoded,
    actor: { ...decoded.actor, targetNodeRid: Buffer.from(decoded.actor.targetNodeRid) },
    payload: { ...decoded.payload, payload: Buffer.from(decoded.payload.payload) }
  }, value, label);
  assertWireEqual(encode(value, context), frames, label);
  if (value.flags === 0) {
    const production = decodeStatefulHeader(bytes[0]);
    assert.equal(production.kind, 'boundSessionSend', label);
    assert.deepEqual(
      encodeBoundSessionSendHeader(production.actor, production.expectedBindingGeneration),
      bytes[0],
      `${label}:production`
    );
  }
}

function generatedName(name) {
  return name
    .split(/[^A-Za-z0-9]+/)
    .filter(Boolean)
    .map((part) => part[0].toUpperCase() + part.slice(1))
    .join('');
}

function codecForType(name) {
  const generated = generatedName(name);
  return typeCodecs.get(name) ?? [codec[`decode${generated}`], codec[`encode${generated}`]];
}

function recipeBytes(recipe) {
  const bytes = Buffer.alloc(recipe.encodedBytes);
  let offset = 0;
  for (const segment of recipe.segments) {
    if (segment.hex !== undefined) {
      const value = Buffer.from(segment.hex, 'hex');
      value.copy(bytes, offset);
      offset += value.length;
    } else {
      bytes.fill(segment.repeatByte, offset, offset + segment.count);
      offset += segment.count;
    }
  }
  assert.equal(offset, recipe.encodedBytes);
  assert.equal(crypto.createHash('sha256').update(bytes).digest('hex'), recipe.sha256);
  return bytes;
}

function operationBytes(entry) {
  if (entry.hex !== undefined) return Buffer.from(entry.hex, 'hex');
  if (entry.byteRecipe !== undefined) return recipeBytes(entry.byteRecipe);
  return undefined;
}

function exerciseLogicalStream(entry) {
  const decoder = new codec.RelocationEnvelopeV1LogicalStreamDecoder(context);
  if (entry.syntheticPriorInputByteCount !== undefined) {
    decoder.setSyntheticPriorInputByteCountForTest(entry.syntheticPriorInputByteCount);
  }
  let complete;
  let supplied = 0;
  for (let index = 0; index < entry.chunksHex.length; ++index) {
    const chunk = Buffer.from(entry.chunksHex[index], 'hex');
    supplied += chunk.length;
    const expected = entry.chunkOutcomes[index];
    let step;
    try {
      step = decoder.push(chunk, index === entry.finalChunkIndex);
    } catch (error) {
      assert.equal(entry.expect, 'reject');
      assert.equal(index, entry.failureChunkIndex, entry.name);
      assert.equal(expected, entry.failureKind);
      assert.ok(error instanceof codec.LogicalDecodeError);
      assert.equal(error.kind, entry.failureKind);
      assert.equal(error.offset, entry.failureOffset);
      const failureKind = error.kind;
      const failureOffset = error.offset;
      chunk.fill(0);
      assert.equal(error.kind, failureKind);
      assert.equal(error.offset, failureOffset);
      if (entry.assertChunkReleasedAfterFailure) {
        assert.throws(() => decoder.push(new Uint8Array(), false));
        assert.equal(error.kind, failureKind);
        assert.equal(error.offset, failureOffset);
      }
      return;
    }
    assert.notEqual(index, entry.failureChunkIndex, 'expected logical failure was not raised');
    chunk.fill(0);
    if (step.state === 'needMore') {
      assert.ok(step.bufferedInputByteCount <= entry.maximumBufferedInputBytes);
      const expectedBuffered = entry.expectedBufferedInputByteCounts?.[index];
      if (expectedBuffered !== null && expectedBuffered !== undefined) {
        assert.equal(step.bufferedInputByteCount, expectedBuffered, entry.name);
      }
    }
    assert.equal(step.consumedByteCount, supplied);
    assert.ok(
      step.continuationDepth <=
        codec.RelocationEnvelopeV1LogicalStreamDecoder.maximumContinuationDepth
    );
    assert.equal(step.state, expected === 'need-more' ? 'needMore' : expected);
    if (step.state === 'complete') complete = step.value;
  }
  assert.equal(entry.expect, 'accept');
  assert.ok(complete !== undefined);
  assert.throws(() => decoder.push(new Uint8Array(), true));
  const canonical = Buffer.concat(entry.chunksHex.map((hex) => Buffer.from(hex, 'hex')));
  assert.deepEqual(
    Buffer.from(codec.encodeRelocationEnvelopeV1LogicalStream(complete, context)),
    canonical
  );
}

function semanticInput(value) {
  if (Array.isArray(value)) return value.map(semanticInput);
  if (value && typeof value === 'object') {
    if (Number.isInteger(value.repeatByte) && Number.isInteger(value.count)) {
      return Uint8Array.from({ length: value.count }, () => value.repeatByte);
    }
    return Object.fromEntries(
      Object.entries(value).map(([name, entry]) =>
        name.endsWith('Hex')
          ? [name.slice(0, -3), Buffer.from(entry, 'hex')]
          : [name, semanticInput(entry)]
      )
    );
  }
  return value;
}

function oracleRoundTrip(format, bytes) {
  switch (format) {
    case 'authority-payload-v1':
      return encodeCanonicalAuthorityPayload(decodeCanonicalAuthorityPayload(bytes));
    case 'instance-activation-recovery-v1':
      return encodeInstanceActivationRecoveryEnvelope(
        decodeInstanceActivationRecoveryEnvelope(bytes)
      );
    case 'relocation-data-chunk-v1':
      return pilot.encodeRelocationDataChunkV1(pilot.decodeRelocationDataChunkV1(bytes));
    case 'relocation-manifest-v1':
      return pilot.encodeRelocationManifestV1(pilot.decodeRelocationManifestV1(bytes));
    case 'relocation-envelope-v1':
      return pilot.encodeRelocationEnvelopeV1(pilot.decodeRelocationEnvelopeV1([bytes]));
    default:
      throw new RangeError(`missing hand-codec oracle for ${format}`);
  }
}

function indexedCases() {
  const cases = [];
  for (const indexed of catalog.fixtures) {
    const fixture = JSON.parse(
      fs.readFileSync(path.join(protocolRoot, indexed.goldenFixture), 'utf8')
    );
    for (const canonical of indexed.canonical) {
      cases.push({ kind: 'canonical', indexed, fixture, entry: canonical });
    }
    for (const malformed of indexed.malformed) {
      cases.push({ kind: 'malformed', indexed, fixture, entry: malformed });
    }
  }
  for (const entry of catalog.operationCases) {
    cases.push({ kind: 'operation', entry });
  }
  return cases;
}

function operationCodec(entry) {
  if (entry.surface.format === 'type') return codecForType(entry.surface.type);
  if (entry.surface.format === 'command') return commands.get(entry.surface.commandId);
  if (entry.surface.format === 'relocation-envelope-v1') {
    return [
      codec.decodeRelocationEnvelopeV1LogicalStream,
      codec.encodeRelocationEnvelopeV1LogicalStream
    ];
  }
  if (entry.surface.format === 'semantic') {
    const validate = (value, operationContext) => {
      codec.validateReplyCommandRuntimePredicates(value, operationContext);
      return value;
    };
    return [validate, validate];
  }
  return durable.get(entry.surface.format);
}

function operationWire(entry) {
  if (entry.surface.format === 'command') {
    return entry.framesHex.map((hex) => Buffer.from(hex, 'hex'));
  }
  return operationBytes(entry);
}

function assertWireEqual(actual, expected, label) {
  if (Array.isArray(expected)) {
    assert.deepEqual(
      actual.map((frame) => Buffer.from(frame)),
      expected,
      label
    );
  } else {
    assert.deepEqual(Buffer.from(actual), expected, label);
  }
}

test('generated TypeScript codec consumes every indexed conformance case', () => {
  assert.equal(catalog.version, 4);
  assert.equal(catalog.fixtures.length, 10);
  assert.equal(
    catalog.fixtures.reduce((count, fixture) => count + fixture.canonical.length, 0),
    14
  );
  assert.equal(
    catalog.fixtures.reduce((count, fixture) => count + fixture.malformed.length, 0),
    19
  );
  assert.equal(catalog.operationCases.filter((entry) => entry.expect === 'accept').length, 35);
  assert.equal(catalog.operationCases.filter((entry) => entry.expect === 'reject').length, 65);
  const boundaryPairs = new Map();
  for (const entry of catalog.operationCases.filter(
    (candidate) => candidate.boundaryPair !== undefined
  )) {
    const entries = boundaryPairs.get(entry.boundaryPair) ?? [];
    entries.push(entry);
    boundaryPairs.set(entry.boundaryPair, entries);
  }
  assert.equal(boundaryPairs.size, 25);
  for (const [operation, entries] of boundaryPairs) {
    assert.deepEqual(
      new Set(entries.map((entry) => entry.expect)),
      new Set(['accept', 'reject']),
      operation
    );
  }

  for (const item of indexedCases()) {
    const operation = item.kind === 'operation' ? item.entry.operation : item.kind;
    const label = `${operation}:${item.entry.name}`;
    if (item.kind === 'canonical') {
      const { indexed, fixture, entry } = item;
      if (indexed.kind === 'command') {
        const bytes = frameBytes(entry, fixture);
        if (indexed.surface.commandId === 36) {
          assertBoundSessionSendFixture(entry, fixture, bytes, label);
          continue;
        }
        const [decode, encode] = commands.get(indexed.surface.commandId);
        assert.deepEqual(
          encode(decode(bytes, context), context).map((frame) => Buffer.from(frame)),
          bytes,
          label
        );
        const [oracleDecode, oracleEncode] = commandOracles.get(indexed.surface.commandId);
        assert.deepEqual(
          oracleEncode(oracleDecode(bytes)).map((frame) => Buffer.from(frame)),
          bytes,
          `${label}:oracle`
        );
      } else {
        const hex = pointer(fixture, entry.pointers.encodedHex ?? entry.pointers.logicalHex);
        const bytes = Buffer.from(hex, 'hex');
        if (indexed.kind === 'durable') {
          const [decode, encode] = durable.get(indexed.surface.format);
          assert.deepEqual(Buffer.from(encode(decode(bytes, context), context)), bytes, label);
        } else {
          const decoded = codec.decodeRelocationEnvelopeV1LogicalStream(bytes, context);
          assert.deepEqual(
            Buffer.from(codec.encodeRelocationEnvelopeV1LogicalStream(decoded, context)),
            bytes,
            label
          );
        }
        assert.deepEqual(
          Buffer.from(oracleRoundTrip(indexed.surface.format, bytes)),
          bytes,
          `${label}:oracle`
        );
      }
      continue;
    }

    if (item.kind === 'malformed') {
      const bytes = frameBytes(item.entry, item.fixture);
      const commandId = item.indexed.surface.commandId;
      const [decode] = commands.get(commandId);
      if (commandId === 36) {
        assert.throws(() => decode([...bytes, boundSessionPayloadFrame], context), undefined, label);
        assert.throws(() => decodeStatefulHeader(bytes[0]), undefined, `${label}:production`);
        continue;
      }
      assert.throws(() => decode(bytes, context), undefined, label);
      const [oracleDecode] = commandOracles.get(commandId);
      assert.throws(() => oracleDecode(bytes), undefined, `${label}:oracle`);
      continue;
    }

    const entry = item.entry;
    if (entry.operation === 'logical-stream') {
      exerciseLogicalStream(entry);
      continue;
    }
    const pair = operationCodec(entry);
    assert.ok(pair, `${label}:codec`);
    const [decode, encode] = pair;
    const wire = operationWire(entry);
    const operationContext =
      entry.operation === 'negotiated-bound'
        ? { runtimePredicates: context.runtimePredicates, ...entry.context }
        : { ...context, ...entry.context };
    const seedContext = entry.operation === 'negotiated-bound' ? context : operationContext;
    let encodeValue;
    if (entry.input !== undefined) encodeValue = semanticInput(entry.input);
    else if (entry.encodeInputHex !== undefined) {
      const seed = decode(Buffer.from(entry.encodeInputHex, 'hex'), seedContext);
      if (entry.encodeMutation !== 'duplicate-first-item') {
        throw new RangeError(`${label}:encode mutation`);
      }
      encodeValue = [seed[0], seed[0]];
    } else if ((entry.directions ?? []).includes('encode')) encodeValue = decode(wire, seedContext);
    for (const direction of entry.directions ?? ['decode']) {
      const directionLabel = `${label}:${direction}`;
      const action =
        direction === 'decode'
          ? () => decode(entry.surface.format === 'semantic' ? encodeValue : wire, operationContext)
          : () => encode(encodeValue, operationContext);
      if (entry.expect === 'reject') {
        const expectedMessage = entry.expectedFailure?.nodeMessage;
        assert.throws(
          action,
          expectedMessage === undefined
            ? undefined
            : (error) => error instanceof Error && error.message.includes(expectedMessage),
          directionLabel
        );
      } else {
        const result = action();
        if (direction === 'encode' && entry.surface.format !== 'semantic') {
          assertWireEqual(result, wire, directionLabel);
        }
        if (direction === 'decode' && entry.decoded !== undefined) {
          assert.deepEqual(result, semanticInput(entry.decoded), directionLabel);
        }
      }
    }
  }
});

test('command 43 generated codec accepts both seal results and rejects malformed bytes', () => {
  const fixture = JSON.parse(
    fs.readFileSync(path.join(protocolRoot, 'golden/session-relocation-barrier-v1.json'), 'utf8')
  );
  for (const entry of fixture.canonical.filter((entry) => entry.command === 43)) {
    const bytes = Buffer.from(entry.hex, 'hex');
    const value = codec.decodeSessionRelocationSealedCommand([bytes], context);
    assert.equal(value.sealResult, entry.decoded.sealResult);
    assert.deepEqual(
      Buffer.from(codec.encodeSessionRelocationSealedCommand(value, context)[0]),
      bytes
    );
    assert.throws(() =>
      codec.encodeSessionRelocationSealedCommand({ ...value, sealResult: 'unknown' }, context)
    );
  }
  for (const entry of fixture.malformed) {
    assert.throws(
      () => codec.decodeSessionRelocationSealedCommand([Buffer.from(entry.hex, 'hex')], context),
      Error,
      entry.name
    );
  }
});

test('boundSessionClose uses shared cross-language bytes', () => {
  const fixture = JSON.parse(
    fs.readFileSync(path.join(protocolRoot, 'golden/bound-session-close-v1.json'), 'utf8')
  );
  const bytes = Buffer.from(fixture.canonical.hex, 'hex');
  const decoded = codec.decodeBoundSessionCloseCommand([bytes], context);
  assert.equal(decoded.actor.actorId, 'player');
  assert.deepEqual(Buffer.from(codec.encodeBoundSessionCloseCommand(decoded, context)[0]), bytes);
  for (const malformed of fixture.malformed)
    assert.throws(
      () => codec.decodeBoundSessionCloseCommand([Buffer.from(malformed.hex, 'hex')], context),
      malformed.name
    );
  assert.throws(() => codec.decodeBoundSessionCloseCommand([bytes, Buffer.alloc(0)], context));
});

test('stateful messages use shared schema bytes', () => {
  const fixture = JSON.parse(fs.readFileSync(path.join(protocolRoot, 'golden/stateful-message-v1.json'), 'utf8'));
  assert.equal(fixture.valid.length, 8);
  assert.equal(fixture.invalid.length, 4);
  for (const vector of fixture.valid) {
    const frames = vector.framesHex.map((hex) => Buffer.from(hex, 'hex'));
    const [decode, encode] = commands.get(vector.commandId);
    assertWireEqual(encode(decode(frames, context), context), frames, vector.name);
  }
  for (const vector of fixture.invalid) {
    const frames = vector.framesHex.map((hex) => Buffer.from(hex, 'hex'));
    const [decode] = commands.get(vector.commandId);
    assert.throws(() => decode(frames, context), undefined, vector.name);
  }
});

const {
  decodeServiceWireRecord,
  encodeServiceWireMessage,
  parseServiceWireMessage,
  serviceWireEncodedSize,
  validateServiceWireMessage,
  ServiceWireParseError,
  ServiceWireValidationError
} = require('../../packages/framework/dist/runtime/foundation/service-wire-protobuf');
const {
  crc32c,
  createRelocationStreamValidator,
  openDurable,
  RUNTIME_RULES,
  sealDurable,
  validateRelocationRecordPayload
} = require('../../packages/framework/dist/runtime/protocol/generated/service_wire_validator.generated');
const { zlink: { framework: { service: { v1: protobuf } } } } =
  require('../../packages/framework/dist/runtime/protocol/generated/service-wire-v1');
const { goldenPath } = require('../../scripts/wire-paths');

const relocationAttachmentParsers = {
  JoinRelocationSavedWorkPayload(bytes) {
    const message = parseServiceWireMessage('JoinRelocationSavedWorkPayload', bytes);
    const metadataEncodedBytes = message.metadata === undefined
      ? 0 : serviceWireEncodedSize('JoinRelocationSavedWorkMetadata', message.metadata);
    return { message, metadataEncodedBytes };
  }
};

function checkV2Protobuf(entry) {
  const frames = entry.framesHex.map((hex) => Buffer.from(hex, 'hex'));
  const [head, payload] = frames;
  const validation = { ...entry.validation };
  if (validation.contexts?.originalOperationKind !== undefined) {
    validation.contexts = {
      originalOperationKind: protobuf.MeshOperationKind[validation.contexts.originalOperationKind]
    };
  }
  const decode = () => {
    if (entry.message === 'ServiceRecord') return decodeServiceWireRecord(frames, validation).value;
    const value = parseServiceWireMessage(entry.message, head);
    if (entry.message === 'RelocationRecordHeader' && payload !== undefined) {
      const result = validateRelocationRecordPayload(value, payload, relocationAttachmentParsers, {
        serializedSize: serviceWireEncodedSize,
        ...validation
      });
      if ('rule' in result) throw new ServiceWireValidationError(result);
      if (result.attachment !== undefined) {
        assert.deepEqual(
          encodeServiceWireMessage('JoinRelocationSavedWorkPayload', result.attachment),
          payload
        );
        const record = value.savedWork.record;
        const { operation, ...missingOperation } = record.body.joinRelocationSavedWork;
        assert.ok(operation);
        assert.deepEqual(validateRelocationRecordPayload({
          ...value,
          savedWork: {
            ...value.savedWork,
            record: { ...record, body: { joinRelocationSavedWork: missingOperation } }
          }
        }, payload, relocationAttachmentParsers, validation), {
          rule: 'required',
          field: 'savedWork.record.body.joinRelocationSavedWork.operation'
        });
      }
    } else {
      validateServiceWireMessage(entry.message, value, validation);
    }
    return value;
  };

  if (entry.layer === 'parse') {
    assert.throws(decode, ServiceWireParseError);
  } else if (entry.layer === 'validator') {
    assert.throws(decode, (error) => {
      assert.ok(error instanceof ServiceWireValidationError);
      assert.equal(error.rule, entry.rule);
      if (entry.field !== undefined) {
        // Golden fields use schema names; the TS validator reports a DTO path.
        const field = entry.field.split('.').at(-1).replace(/_([a-z])/g, (_, letter) => letter.toUpperCase());
        assert.equal(error.field.split('.').at(-1), field);
      }
      return true;
    });
  } else {
    assert.deepEqual(encodeServiceWireMessage(entry.message, decode()), head);
  }
}

function checkV2Durable(entry) {
  const bytes = Buffer.from(entry.hex, 'hex');
  const result = openDurable(entry.message, bytes);
  if (entry.layer === 'durable-envelope') {
    assert.deepEqual(result, { rule: entry.rule, field: entry.field });
  } else {
    assert.ok('body' in result);
    const value = parseServiceWireMessage(entry.message, result.body);
    validateServiceWireMessage(entry.message, value, {});
    const canonical = sealDurable(entry.message, encodeServiceWireMessage(entry.message, value));
    assert.equal(Buffer.from(canonical).toString('hex'), bytes.toString('hex'));
  }
}

function checkV2RelocationStream(entry) {
  const bytes = Buffer.from(entry.streamHex, 'hex');
  const read = (chunks, expectedCrc32c = entry.expectedCrc32c ?? entry.streamCrc32c) => {
    const records = [];
    const stream = createRelocationStreamValidator({
      declaredBytes: entry.declaredBytes ?? entry.streamLength,
      expectedCrc32c,
      parseHeader: (head) => parseServiceWireMessage('RelocationRecordHeader', head),
      attachmentParsers: relocationAttachmentParsers,
      validation: { serializedSize: serviceWireEncodedSize },
      onRecord: (header, payload) => records.push({ header, payload })
    });
    for (const chunk of chunks) {
      const error = stream.push(chunk);
      if (error !== null) return { error, records };
    }
    return { error: stream.finish(), records };
  };
  const { error, records } = read([bytes]);
  assert.equal(error?.rule, entry.rule);
  if (entry.rule === undefined) {
    assert.equal(records.length, entry.records);
    const rebuilt = records.flatMap(({ header, payload }) => {
      const head = encodeServiceWireMessage('RelocationRecordHeader', header);
      return [Writer.create().uint32(head.length).finish(), head, payload];
    });
    assert.deepEqual(Buffer.concat(rebuilt), bytes);
    const expected = { error: null, records };
    assert.deepEqual(
      read(Array.from(bytes.keys(), (index) => bytes.subarray(index, index + 1))),
      expected
    );
    for (let split = 0; split <= bytes.length; split += 1) {
      assert.deepEqual(read([bytes.subarray(0, split), bytes.subarray(split)]), expected);
    }
    assert.deepEqual(read([bytes], (entry.streamCrc32c ^ 1) >>> 0), {
      error: { rule: 'relocation-stream-crc32c', field: 'crc32c' },
      records
    });
  }
}

function checkV2Checksum(entry) {
  assert.equal(crc32c(Buffer.from(entry.inputHex, 'hex')), entry.crc32c);
  if (entry.layer === 'runtime') {
    assert.ok(Object.hasOwn(RUNTIME_RULES, entry.rule));
    assert.notEqual(entry.crc32c, entry.expectedCrc32c);
  } else {
    assert.equal(entry.crc32c, entry.expectedCrc32c);
    assert.equal(entry.frozenRecordHex.join(''), entry.inputHex);
    assert.equal(entry.frozenRecordHex.length, entry.boundaryRecordCount);
  }
}

const canonicalRegressions = JSON.parse(
  fs.readFileSync(goldenPath('canonical-wire-regressions-v1.json'), 'utf8')
);

for (const name of fs.readdirSync(goldenPath('')).filter((name) => name.endsWith('-v2.json')).sort()) {
  const fixture = JSON.parse(fs.readFileSync(goldenPath(name), 'utf8'));
  if (fixture.generator !== 'gen/golden-v2/generate.mjs') continue;
  for (const entry of [...fixture.canonical, ...(fixture.reject ?? [])]) {
    test(`${name}: ${entry.name}`, () => {
      if (entry.framesHex !== undefined) checkV2Protobuf(entry);
      else if (entry.hex !== undefined) checkV2Durable(entry);
      else if (entry.streamHex !== undefined) checkV2RelocationStream(entry);
      else if (entry.inputHex !== undefined) checkV2Checksum(entry);
      else if (entry.enum !== undefined) {
        for (const row of entry.values) {
          assert.equal(protobuf[entry.enum][row.protoName], row.number);
        }
      } else if (entry.value !== undefined && fixture.format === 'canonical-wire-regressions-v2') {
        // These cases are copied unchanged and exercised by the v1 authority/storage contracts.
        const source = entry.legacy.replace(/\[(\d+)\]/g, '.$1').replaceAll('.', '/');
        assert.deepEqual(entry.value, pointer(canonicalRegressions, '/' + source));
      } else {
        assert.fail('Unrecognized service wire v2 fixture.');
      }
    });
  }
}

const { zlink: { framework: { channel: { v1: { ChannelHeader } } } } } =
  require('../../packages/framework/dist/runtime/channels/generated/channel-header-v1');
const validatorBoundaries = JSON.parse(
  fs.readFileSync(goldenPath('protobuf-validator-boundaries-v2.json'), 'utf8')
);
for (const [index, vector] of validatorBoundaries.metadata.entries()) {
  test(`protobuf-validator-boundaries-v2.json: metadata ${index}`, () => {
    const entry = { key: vector.key, value: vector.unit.repeat(vector.repeat) };
    const channelEntry = entry.value === '' ? { key: entry.key } : entry;
    assert.equal(ChannelHeader.encode({ metadata: [channelEntry] }).len, vector.encodedBytes);
    const bytes = encodeServiceWireMessage('MetadataFrame', { items: [entry] });
    const value = parseServiceWireMessage('MetadataFrame', bytes);
    assert.deepEqual(value.items, [entry]);
    const validate = () => validateServiceWireMessage('MetadataFrame', value, {});
    if (vector.error === null) assert.doesNotThrow(validate);
    else assert.throws(validate, { name: ServiceWireValidationError.name, rule: vector.error });
  });
}

for (const vector of validatorBoundaries.wireUtf8) {
  test(`protobuf-validator-boundaries-v2.json: UTF-8 ${vector.hex}`, () => {
    const decode = () => parseServiceWireMessage('MetadataEntry', Buffer.from(vector.hex, 'hex'));
    if (vector.value === null) assert.throws(decode, ServiceWireParseError);
    else assert.equal(decode().key, vector.value);
  });
}
