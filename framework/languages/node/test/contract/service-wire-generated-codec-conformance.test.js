const assert = require('node:assert/strict');
const fs = require('node:fs');
const { test } = require('node:test');
const { Writer } = require('protobufjs/minimal');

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
    let parsedHeaderCount = 0;
    const stream = createRelocationStreamValidator({
      declaredBytes: entry.declaredBytes ?? entry.streamLength,
      expectedCrc32c,
      parseHeader: (head) => {
        parsedHeaderCount += 1;
        return parseServiceWireMessage('RelocationRecordHeader', head);
      },
      attachmentParsers: relocationAttachmentParsers,
      validation: { serializedSize: serviceWireEncodedSize },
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

  assert.doesNotThrow(() => validateServiceWireMessage('ServiceRecord', value, { ...context, frameCount: 1 }));
  assert.deepEqual(encodeServiceWireMessage('ServiceRecord', value), accepted);
  assert.equal(
    decodeServiceWireRecord([accepted], context).value.reply.tail.case_4.rejectionMessage,
    value.reply.tail.case_4.rejectionMessage
  );

  const expected = { name: ServiceWireValidationError.name, rule: 'nonempty-text16' };
  assert.throws(() => decodeServiceWireRecord([rejected], context), expected);
  value.reply.tail.case_4.rejectionMessage = '';
  assert.throws(
    () => validateServiceWireMessage('ServiceRecord', value, { ...context, frameCount: 1 }),
    expected
  );
});

test('v2 carries a 16 MiB application payload in the original frame', () => {
  const { canonical } = JSON.parse(
    fs.readFileSync(goldenPath('protobuf-operation-boundaries-v2.json'), 'utf8')
  );
  const vector = canonical.find(({ name }) => name === 'boundary-negotiated-bound-accept');
  const head = Buffer.from(vector.framesHex[0], 'hex');
  const payload = Buffer.alloc(16 * 1024 * 1024);
  const frames = [head, payload];
  assert.equal(decodeServiceWireRecord(frames, { maxPayloadBytes: payload.length }).payload, payload);
  assert.throws(
    () => decodeServiceWireRecord(frames, { maxPayloadBytes: payload.length - 1 }),
    { name: ServiceWireValidationError.name, rule: 'payload-frame-size' }
  );
});
