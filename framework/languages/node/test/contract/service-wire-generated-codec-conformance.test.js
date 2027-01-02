const { serviceRecord } = require('./helpers/framework-record');
const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const fs = require('node:fs');
const { test } = require('node:test');
const { Writer } = require('protobufjs/minimal');

const {
  decodeServiceWireRecord,
  encodeServiceWireMessage,
  parseServiceWireMessage,
  receivedServiceWireBytes,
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
const {
  ServiceRelocationAuthorityPayloadCodec
} = require('../../packages/framework/dist/runtime/foundation/service-relocation-runtime');
const { envelopes: storedRelocationEnvelopes } = require('./fixtures/zlau-relocation-state-golden.json');
const {
  decodeAuthorityAggregate,
  encodeAuthorityAggregate
} = require('../../packages/framework/dist/runtime/locations/authority-relocation-record');
const {
  ZLinkAggregateInventoryStore
} = require('../../packages/framework/dist/runtime/locations/aggregate-inventory-store');
const {
  createEmptyInMemoryLocationStoreForTesting
} = require('../../packages/framework/dist/runtime/locations/provider-store-helpers');
const { ZLinkFrameworkErrorKind } = require('../../packages/framework/dist/contracts');

function pointer(document, value) {
  return value
    .split('/')
    .slice(1)
    .reduce(
      (current, segment) => current[segment.replaceAll('~1', '/').replaceAll('~0', '~')],
      document
    );
}

const relocationAttachmentParsers = {
  JoinRelocationSavedWorkPayload(bytes) {
    const message = parseServiceWireMessage('JoinRelocationSavedWorkPayload', bytes);
    const metadataEncodedBytes = message.metadata === undefined
      ? 0 : receivedServiceWireBytes(message.metadata).byteLength;
    return { message, metadataEncodedBytes };
  }
};

// Shared vectors name fields by schema type. Pin the full generated TypeScript
// validation path for each vector, including the ServiceRecord oneof.
const validatorFields = {
  zeroOperationId: 'actorCreate.operation',
  actorJoinAcceptedNotAdvertised: 'reply.tail.case_2.join.case_1.receiveChunkLimitBytes',
  actorJoinAcceptedZeroMembershipEpoch: 'reply.tail.case_2.join.case_1.membershipEpoch',
  actorJoinInvalidJoinResultDiscriminant: 'reply.tail.case_2.join.selectedCase',
  actorJoinAcceptedReceiveChunkLimitExceedsBound: 'reply.tail.case_2.join.case_1.receiveChunkLimitBytes',
  descriptorWithoutPayloadFrame: 'actorJoin.payloadDescriptor',
  payloadFrameWithoutDescriptor: 'actorJoin.payloadDescriptor',
  'malformed-fence': 'actorJoin.actor.actorObjectGeneration',
  'zero-correlation': 'boundSessionClose.correlation',
  'zero-binding-generation': 'boundSessionClose.session.retiredBindingGeneration',
  zeroSessionOwnerNodeGeneration: 'boundSessionReplaced.retiredSession.sessionOwnerNodeGeneration',
  zeroRetiredBindingGeneration: 'boundSessionReplaced.retiredSession.retiredBindingGeneration',
  zeroExpectedBindingGeneration: 'boundSessionSend.expectedBindingGeneration',
  'bound-session-unbound-v2.json:zeroActorObjectGeneration': 'boundSessionUnbound.actorObjectGeneration',
  'bound-session-unbound-v2.json:missingSession': 'boundSessionUnbound.session',
  'bound-session-reply-v2.json:missingOperation': 'boundSessionReply.operation',
  'bound-session-reply-v2.json:zeroBindingGeneration': 'boundSessionReply.sourceBindingGeneration',
  'bound-session-reply-v2.json:zeroSessionSequence': 'boundSessionReply.sourceSessionSequence',
  'bound-session-reply-v2.json:successWithFailureCode': 'boundSessionReply.failureCode',
  'bound-session-reply-v2.json:repliedWithFailure': 'reply.tail',
  'bound-session-reply-v2.json:repliedWithPayload': 'reply.tail',
  'bound-session-reply-v2.json:repliedToChannelRequest': 'reply.tail',
  'bound-session-reply-v2.json:failureWithPayload': 'boundSessionReply.payloadDescriptor',
  'bound-session-reply-v2.json:failureWithoutCode': 'boundSessionReply.failureCode',
  'bound-session-reply-v2.json:failureWithMismatchedCode': 'boundSessionReply.failureCode',
  'boundary-integer-reject': 'applicationVersion',
  'opaque-node-generation-zero': 'targetNodeGeneration',
  'bounded-object-generation-overflow': 'actorObjectGeneration',
  'tlv-encode-capability-missing': 'protocolCapabilities',
  'tlv-encode-field-range': 'placementWeight',
  'boundary-field-reject': 'actorSend.sourceActor.actorId',
  'field-absent-with-internal-generation': 'actorSend.sourceActor.actorId',
  'boundary-payload-reject': 'nodeSend.payloadDescriptor',
  'boundary-negotiated-bound-reject': 'nodeSend.payloadBytes',
  'client-server-negotiated-payload-bound': 'nodeSend.payloadBytes',
  'boundary-runtime-predicate-reject': 'reply.failureCode',
  'terminal-predicate': 'reply.failureCode',
  'boundary-liveness-ack-store-id-length-reject': 'livenessAck.storeTime.storeId',
  'boundary-liveness-ack-store-id-missing-reject': 'livenessAck.storeTime.storeId',
  'boundary-liveness-ack-store-time-missing-reject': 'livenessAck.storeTime.storeTimeMs',
  'terminal-taxonomy-boundary-failure': 'failureCode',
  'nul-text': 'items[0]',
  'metadata-nonadjacent-duplicate-key': 'items[2]',
  'client-server-negotiated-context-negative': 'nodeSend.payloadBytes',
  relocationStateZeroTargetAttemptGeneration: 'relocationState.targetAttemptGeneration',
  relocationDataDescriptorWithoutFrame: 'relocationData.record.body',
  relocationDataFrameWithoutDescriptor: 'relocationData.record.body',
  relocationPrepareWithFrame: 'relocationPrepare.payloadBytes',
  maintenanceReplyRelayMissingFailureCode: 'replyRelay.failureCode',
  unknownCommand: 'command',
  zeroProbeId: 'livenessProbe.probeId',
  reservedPublicOnlyFirst: 'reply.failureCode',
  reservedPublicOnlyLast: 'reply.failureCode',
  unknownAfterRelocationDataLost: 'reply.failureCode',
  metadataFrameWithoutEntries: 'nodeSend.metadata.items',
  missingSealResult: 'sessionRelocationSealed.sealResult',
  unknownSealResult: 'sessionRelocationSealed.sealResult',
  spotSendMissingMessageFollowHopCount: 'spotSend.messageFollowHopCount',
  'actorRequest-zeroDeadline': 'actorRequest.deadlineUnixMs',
  actorRequestMessageFollowHopCountOverLimit: 'actorRequest.messageFollowHopCount',
  zeroTargetNodeGeneration: 'userSpotClose.target.targetNodeGeneration',
  zeroCorrelation: 'userSpotCreate.correlation',
  'actor-create-v2.json:missingTargetNodeRid': 'actorCreate.targetNodeRid',
  'actor-create-v2.json:zeroTargetNodeGeneration': 'actorCreate.targetNodeGeneration',
  'actor-create-v2.json:missingPayloadDescriptor': 'actorCreate.payloadDescriptor',
  'user-spot-create-v2.json:missingTargetNodeRid': 'userSpotCreate.targetNodeRid',
  'user-spot-create-v2.json:zeroTargetNodeGeneration': 'userSpotCreate.targetNodeGeneration',
  'user-spot-create-v2.json:missingPayloadDescriptor': 'userSpotCreate.payloadDescriptor',
  'creation-operation-terminal-v2.json:rejectedWithoutObject': 'creation.case_3.actorId',
  'creation-operation-terminal-v2.json:rejectedWithoutGeneration':
    'creation.case_3.actorObjectGeneration'
};

function checkV2Protobuf(entry, fixtureName) {
  const frames = entry.framesHex.map((hex) => Buffer.from(hex, 'hex'));
  const [head, payload] = frames;
  const validation = { ...entry.validation };
  if (validation.contexts?.originalOperationKind !== undefined) {
    validation.contexts = {
      originalOperationKind: protobuf.MeshOperationKind[validation.contexts.originalOperationKind]
    };
  }
  const decode = () => {
    if (entry.message === 'ServiceRecord') return decodeServiceWireRecord(serviceRecord(frames), validation).value;
    const value = parseServiceWireMessage(entry.message, head);
    if (entry.message === 'RelocationRecordHeader' && payload !== undefined) {
      const result = validateRelocationRecordPayload(value, payload, relocationAttachmentParsers, {
        serializedSize: (_message, value) => receivedServiceWireBytes(value)?.byteLength ?? Number.NaN,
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
      const key = `${fixtureName}:${entry.name}`;
      const lookup = Object.hasOwn(validatorFields, key) ? key : entry.name;
      assert.ok(Object.hasOwn(validatorFields, lookup), key);
      const expected = validatorFields[lookup];
      if (entry.field !== undefined) {
        const leaf = entry.field.split('.').at(-1).replace(/_([a-z])/g, (_, letter) => letter.toUpperCase());
        assert.equal(expected.split('.').at(-1), leaf, entry.name);
      }
      assert.equal(error.field, expected, entry.field);
      return true;
    });
  } else {
    const record = decode();
    if (entry.name === 'actorRequest-deadline') {
      assert.equal(record.actorRequest.deadlineUnixMs, 1735689600000n);
    }
    assert.deepEqual(encodeServiceWireMessage(entry.message, record), head);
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
    let parsedHeaderCount = 0;
    const stream = createRelocationStreamValidator({
      declaredBytes: entry.declaredBytes ?? entry.streamLength,
      expectedCrc32c,
      parseHeader: (head) => {
        parsedHeaderCount += 1;
        return parseServiceWireMessage('RelocationRecordHeader', head);
      },
      attachmentParsers: relocationAttachmentParsers,
      validation: { serializedSize: (_message, value) => receivedServiceWireBytes(value)?.byteLength ?? Number.NaN },
      onRecord: (header, payload) => records.push({ header, payload })
    });
    for (const chunk of chunks) {
      const error = stream.push(chunk);
      if (error !== null) {
        assert.deepEqual(stream.push(new Uint8Array()), error);
        assert.deepEqual(stream.finish(), error);
        return { error, records, parsedHeaderCount };
      }
    }
    const error = stream.finish();
    if (error === null) {
      assert.deepEqual(stream.push(new Uint8Array()), {
        rule: 'relocation-stream-record-order', field: 'afterFinish'
      });
    }
    return { error, records, parsedHeaderCount };
  };
  const { error, records, parsedHeaderCount } = read([bytes]);
  assert.equal(error?.rule, entry.rule);
  if (entry.rule === undefined) {
    assert.equal(records.length, entry.records);
    assert.equal(parsedHeaderCount, records.length);
    const rebuilt = records.flatMap(({ header, payload }) => {
      const head = encodeServiceWireMessage('RelocationRecordHeader', header);
      return [Writer.create().uint32(head.length).finish(), head, payload];
    });
    assert.deepEqual(Buffer.concat(rebuilt), bytes);
    const expected = { error: null, records, parsedHeaderCount };
    assert.deepEqual(
      read(Array.from(bytes.keys(), (index) => bytes.subarray(index, index + 1))),
      expected
    );
    for (let split = 0; split <= bytes.length; split += 1) {
      assert.deepEqual(read([bytes.subarray(0, split), bytes.subarray(split)]), expected);
    }
    assert.deepEqual(read([bytes], (entry.streamCrc32c ^ 1) >>> 0), {
      error: { rule: 'relocation-stream-crc32c', field: 'crc32c' },
      records,
      parsedHeaderCount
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

function checkStoredRelocationState({ phase, payloadHex }) {
  const base = Buffer.from(require(goldenPath('durable-authority-v1.json')).encodedHex, 'hex');
  const wrapped = Buffer.from(storedRelocationEnvelopes[phase], 'hex');
  const slot = Buffer.from(payloadHex, 'hex');
  assert.notEqual(wrapped.indexOf(slot), -1);

  const codec = new ServiceRelocationAuthorityPayloadCodec();
  assert.deepEqual(codec.read(wrapped), {
    aggregateId: '00000000-0000-0001-0000-000000000002',
    aggregateGeneration: 2n,
    targetAttemptGeneration: 0n,
    reference: 'root/1',
    checksumCrc32c: canonicalRegressions.B.expected.relocationChecksumCrc32c,
    sourceNodeRid: 's',
    sourceNodeGeneration: 3n,
    sourceOwnerId: 'o',
    sourceOwnerLeaseGeneration: 4n,
    targetNodeRid: '',
    targetNodeGeneration: 0n,
    targetOwnerId: '',
    targetOwnerLeaseGeneration: 0n,
    coordinatorOwnerId: 'c',
    coordinatorLeaseGeneration: 7n,
    coordinatorNodeRid: 'q',
    coordinatorNodeGeneration: 8n,
    coordinatorExpectedStoreVersion: '',
    phase: { preparing: 1, captured: 2 }[phase],
    applicationVersion: 9n,
    sourceCleanupState: 0
  });
  assert.deepEqual(codec.clear(wrapped, 'root/1'), base);
}

async function checkAggregateInventory({ input, expected }) {
  const provider = createEmptyInMemoryLocationStoreForTesting();
  const inventory = new ZLinkAggregateInventoryStore(provider);
  const aggregateId = '01234567-89ab-cdef-0123-456789abcdef';
  const digest = await inventory.store({
    aggregateId: { value: aggregateId },
    aggregateGeneration: 1n,
    participants: [{
      authorityKey: { value: input.authorityKey },
      expectedStoreVersion: { value: input.expectedStoreVersion },
      ownerTransition: input.ownerTransition,
      authorityPayload: Buffer.from(input.authorityPayloadHex, 'hex'),
      membershipMutation: Buffer.from(input.membershipMutationHex, 'hex')
    }]
  });
  assert.equal(digest, expected.digestSha256);
  assert.equal(digest, expected.sourceInventorySha256);
  assert.equal(
    createHash('sha256').update(Buffer.from(expected.rootDigestInputJcsHex, 'hex')).digest('hex'),
    digest
  );
  const prefix = `zlink:v11:aggregate-inventory:${aggregateId}:1:`;
  const scan = await provider.scan({ prefix, limit: 256 });
  assert.equal(scan.kind, 'page');
  const stored = scan.value.items;
  const root = stored.find((item) => item.key.value === `${prefix}root`);
  assert.ok(root);
  assert.equal(Buffer.from(root.value.bytes).toString('hex'), expected.rootJcsHex);
  const pages = stored.filter((item) => item.key.value.startsWith(`${prefix}page:`));
  assert.equal(pages.length, 1);
  assert.equal(Buffer.from(pages[0].value.bytes).toString('hex'), expected.pageJcsHex);
  assert.equal(createHash('sha256').update(pages[0].value.bytes).digest('hex'), expected.pageSha256);
}

const generatedFixtures = {
  'actor-create-v2.json': [2, 6],
  'actor-join-reply-v2.json': [4, 6],
  'actor-join-request-v2.json': [4, 2],
  'bound-session-close-v2.json': [1, 4],
  'bound-session-replaced-v2.json': [1, 4],
  'bound-session-reply-v2.json': [3, 10],
  'bound-session-unbound-v2.json': [1, 2],
  'bound-session-send-v2.json': [3, 3],
  'canonical-wire-regressions-v2.json': [5, 2],
  'creation-operation-terminal-v2.json': [4, 3],
  'instance-activation-recovery-v2.json': [1, 6],
  'protobuf-operation-boundaries-v2.json': [14, 22],
  'relocation-control-v2.json': [11, 5],
  'relocation-data-chunk-v2.json': [1, 6],
  'relocation-envelope-v2.json': [1, 6],
  'relocation-manifest-v2.json': [1, 6],
  'reply-relay-v2.json': [2, 1],
  'service-decoder-fixtures-v2.json': [3, 8],
  'session-relocation-barrier-v2.json': [5, 3],
  'stateful-message-v2.json': [8, 3],
  'user-spot-close-v2.json': [1, 2],
  'user-spot-create-v2.json': [2, 6],
  'zljr-v2.json': [2, 0]
};

assert.deepEqual(
  fs.readdirSync(goldenPath('')).filter((name) => name.endsWith('-v2.json')).sort(),
  [...Object.keys(generatedFixtures), 'authority-aggregate-relocation-v2.json',
    'protobuf-validator-boundaries-v2.json'].sort()
);
for (const [name, [canonicalCount, rejectCount]] of Object.entries(generatedFixtures)) {
  const fixture = JSON.parse(fs.readFileSync(goldenPath(name), 'utf8'));
  assert.equal(fixture.generator, 'gen/golden-v2/generate.mjs', name);
  assert.equal(fixture.canonical.length, canonicalCount, name);
  assert.equal((fixture.reject ?? []).length, rejectCount, name);
  for (const entry of [...fixture.canonical, ...(fixture.reject ?? [])]) {
    test(`${name}: ${entry.name}`, async () => {
      if (entry.framesHex !== undefined) checkV2Protobuf(entry, name);
      else if (entry.hex !== undefined) checkV2Durable(entry);
      else if (entry.streamHex !== undefined) checkV2RelocationStream(entry);
      else if (entry.inputHex !== undefined) checkV2Checksum(entry);
      else if (entry.enum !== undefined) {
        for (const row of entry.values) {
          assert.equal(protobuf[entry.enum][row.protoName], row.number);
        }
      } else if (entry.value !== undefined && fixture.format === 'canonical-wire-regressions-v2') {
        const source = entry.legacy.replace(/\[(\d+)\]/g, '.$1').replaceAll('.', '/');
        assert.deepEqual(entry.value, pointer(canonicalRegressions, '/' + source));
        if (entry.name.startsWith('B.records.')) checkStoredRelocationState(entry.value);
        else if (entry.name === 'E.aggregateStorage') await checkAggregateInventory(entry.value);
        else assert.fail(`Unknown retained storage fixture ${entry.name}.`);
      } else {
        assert.fail('Unrecognized service wire v2 fixture.');
      }
    });
  }
}

const aggregateFixture = require(goldenPath('authority-aggregate-relocation-v2.json'));
const aggregateRejections = {
  'prepared-null-target': /target does not match its phase/,
  'preparing-with-target': /target does not match its phase/,
  'partial-marker': /marker must be complete or absent/,
  'empty-aggregate': /marker must be complete or absent/,
  'number-generation': /integer must be a decimal uint64 string/,
  'unknown-phase': /identity or phase is invalid/,
  'uppercase-uuid': /identity or phase is invalid/,
  'bad-inventory-sha': /identity or phase is invalid/,
  'target-missing-attempt': /integer must be a decimal uint64 string/
};
assert.equal(aggregateFixture.cases.length, 19);
for (const { name, expect, aggregate } of aggregateFixture.cases) {
  test(`authority-aggregate-relocation-v2.json: ${name}`, () => {
    const decode = () => decodeAuthorityAggregate(aggregate);
    if (expect === 'accept') {
      const { marker, relocation } = decode();
      assert.deepEqual(encodeAuthorityAggregate(marker, relocation), aggregate);
    } else if (name === 'relocation-with-completion-field') {
      assert.throws(decode, {
        kind: ZLinkFrameworkErrorKind.DataLost,
        message: /relocation contains unknown fields/
      });
    } else {
      assert.ok(Object.hasOwn(aggregateRejections, name), name);
      assert.throws(decode, { name: TypeError.name, message: aggregateRejections[name] });
    }
  });
}

const { zlink: { framework: { channel: { v1: { ChannelHeader } } } } } =
  require('../../packages/framework/dist/runtime/channels/generated/channel-header-v1');
const validatorBoundaries = JSON.parse(
  fs.readFileSync(goldenPath('protobuf-validator-boundaries-v2.json'), 'utf8')
);
assert.equal(validatorBoundaries.metadata.length, 6);
assert.equal(validatorBoundaries.wireUtf8.length, 4);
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

test('v2 reply requires a nonempty Stream bind rejection message', () => {
  const context = {
    contexts: { originalOperationKind: protobuf.MeshOperationKind.MESH_OPERATION_KIND_STREAM_BIND }
  };
  const value = {
    reply: {
      correlation: 1n,
      terminalResult: protobuf.RequestTerminalResult.REQUEST_TERMINAL_RESULT_REJECTED,
      failureCode: protobuf.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_REJECTED,
      tail: { case_4: { rejectionMessage: 'already signed in' } }
    }
  };
  const accepted = Buffer.from('a2011d0801106b1810221522130a11616c7265616479207369676e656420696e', 'hex');
  const rejected = Buffer.from('a2010a0801106b181022022200', 'hex');

  assert.doesNotThrow(() => validateServiceWireMessage('ServiceRecord', value, { ...context, payloadBytes: 0 }));
  assert.deepEqual(encodeServiceWireMessage('ServiceRecord', value), accepted);
  assert.equal(
    decodeServiceWireRecord(serviceRecord([accepted]), context).value.reply.tail.case_4.rejectionMessage,
    value.reply.tail.case_4.rejectionMessage
  );

  const expected = { name: ServiceWireValidationError.name, rule: 'nonempty-text16' };
  assert.throws(() => decodeServiceWireRecord(serviceRecord([rejected]), context), expected);
  value.reply.tail.case_4.rejectionMessage = '';
  assert.throws(
    () => validateServiceWireMessage('ServiceRecord', value, { ...context, payloadBytes: 0 }),
    expected
  );
});

test('v2 carries a 16 MiB application payload as a view of the original record', () => {
  const { canonical } = JSON.parse(
    fs.readFileSync(goldenPath('protobuf-operation-boundaries-v2.json'), 'utf8')
  );
  const vector = canonical.find(({ name }) => name === 'boundary-negotiated-bound-accept');
  const head = Buffer.from(vector.framesHex[0], 'hex');
  const payload = Buffer.alloc(16 * 1024 * 1024);
  const frames = serviceRecord([head, payload]);
  const decoded = decodeServiceWireRecord(frames, { maxPayloadBytes: payload.length }).payload;
  assert.equal(decoded.byteLength, payload.length);
  assert.equal(decoded.buffer, frames[0].buffer);
  assert.equal(decoded.byteOffset, frames[0].byteOffset + 5 + head.length);
  assert.throws(
    () => decodeServiceWireRecord(frames, { maxPayloadBytes: payload.length - 1 }),
    { name: ServiceWireValidationError.name, rule: 'payload-frame-size' }
  );
});
