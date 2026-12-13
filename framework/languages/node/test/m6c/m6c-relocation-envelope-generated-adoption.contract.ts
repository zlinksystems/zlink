import { readRelocationStream } from './relocation-stream-fixture';
import { goldenPath } from '../../scripts/wire-paths';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { Reader } from 'protobufjs/minimal';
import {
  createServiceRelocationStreamDecoder,
  encodeServiceRelocationEnvelope
} from '../../packages/framework/src/runtime/foundation/service-relocation-runtime';
import {
  encodeDelimitedServiceWireMessage,
  parseServiceWireMessage,
  type ServiceWireValue
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';

const fixture = JSON.parse(readFileSync(goldenPath('relocation-envelope-v2.json'), 'utf8')) as {
  canonical: { streamHex: string; streamCrc32c: number }[];
  reject: {
    name: string;
    streamHex: string;
    declaredBytes: number;
    expectedCrc32c: number;
    rule: string;
  }[];
};
const canonical = fixture.canonical[0]!;

test('the active relocation stream round-trips the v2 golden at every chunk boundary', () => {
  const stream = Buffer.from(canonical.streamHex, 'hex');
  for (let split = 0; split <= stream.length; split++) {
    const decoder = createServiceRelocationStreamDecoder(stream.length, canonical.streamCrc32c, 7n);
    decoder.push(stream.subarray(0, split));
    decoder.push(stream.subarray(split));
    const envelope = decoder.finish();
    assert.deepEqual(
      encodeServiceRelocationEnvelope(envelope, envelope.applicationVersion!),
      stream
    );
  }
});

for (const vector of fixture.reject) {
  test(`active relocation stream rejects ${vector.name}`, () => {
    const decoder = createServiceRelocationStreamDecoder(
      vector.declaredBytes,
      vector.expectedCrc32c,
      1n
    );
    assert.throws(
      () => {
        decoder.push(Buffer.from(vector.streamHex, 'hex'));
        decoder.finish();
      },
      { rule: vector.rule }
    );
  });
}

test('relocation projection rejects missing participants and timer references', () => {
  const reader = Reader.create(Buffer.from(canonical.streamHex, 'hex'));
  const stream = reader.buf;
  const records: { header: ServiceWireValue; payload: Uint8Array }[] = [];
  while (reader.pos < reader.len) {
    const headerLength = reader.uint32();
    const header = parseServiceWireMessage(
      'RelocationRecordHeader',
      stream.subarray(reader.pos, reader.pos + headerLength)
    );
    reader.pos += headerLength;
    const length = Number(header.payloadLength ?? 0n);
    records.push({ header, payload: stream.subarray(reader.pos, reader.pos + length) });
    reader.pos += length;
  }
  const encode = (values: typeof records) =>
    Buffer.concat(
      values.flatMap(({ header, payload }) => [
        encodeDelimitedServiceWireMessage('RelocationRecordHeader', header),
        payload
      ])
    );
  const noParticipants = records.filter(({ header }) => header.root !== undefined);
  assert.throws(
    () => readRelocationStream(encode(noParticipants), 1n),
    /application-state inventory/
  );
  const missingParticipant = records.filter(
    ({ header }) =>
      (header.applicationState as { participantId?: bigint } | undefined)?.participantId !== 3n
  );
  assert.throws(
    () => readRelocationStream(encode(missingParticipant), 1n),
    /outside its inventory|unknown participant/
  );
  const noTimer = records.filter(({ header }) => header.timerRegistration === undefined);
  assert.throws(() => readRelocationStream(encode(noTimer), 1n), /unknown timer/);
});
