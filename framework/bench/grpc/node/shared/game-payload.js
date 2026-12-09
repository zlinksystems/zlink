// SPDX-License-Identifier: MPL-2.0
'use strict';

const fs = require('node:fs');
const path = require('node:path');

const FIXTURE_PATH = path.join(__dirname, '..', '..', 'ladder-mixed-payload.json');
const fixture = JSON.parse(fs.readFileSync(FIXTURE_PATH, 'utf8'));
const ITEM_COUNTS = fixture.itemCounts;

const RUN_BASE = 1_000_000_000n;
const RUN_LIMIT = 9_000_000_000n;
const SEQ_BASE = 1_000_000_000_000_000n;
const STREAM_STRIDE = 1_000_000_000_000n;
const STREAM_LIMIT = 900n;
const TIMESTAMP_BASE = 1_000_000_000_000_000_000n;
const INT64_MAX = (1n << 63n) - 1n;

function bounded(value, limit, name) {
  const integer = BigInt(value);
  if (integer < 0n || integer >= limit) {
    throw new RangeError(`JSON benchmark ${name} is out of range`);
  }
  return integer;
}

function encodeRun(run) {
  return RUN_BASE + bounded(run, RUN_LIMIT, 'run');
}

function encodeSequence(stream, sequence) {
  return SEQ_BASE + bounded(stream, STREAM_LIMIT, 'stream') * STREAM_STRIDE
    + bounded(sequence, STREAM_STRIDE, 'sequence');
}

const DISPLAY_NAMES = fixture.fields.find(field => field.name === 'displayName').valueByPayloadSize;

class GameItem {
  constructor(count, id, slot) {
    this.count = count;
    this.id = id;
    this.slot = slot;
  }
}

class GameMessage {
  constructor(displayName, run, phase, sequence, sentNs, stream) {
    this.displayName = displayName;
    // The Framework int64 schema decodes decimal JSON strings to bigint.
    this.gold = 987654321n;
    this.heading = 271;
    this.hp = 287n;
    this.items = [];
    this.level = 42n;
    this.mp = 164n;
    this.online = true;
    this.phase = bounded(phase, 2n, 'phase');
    this.playerId = 'player-0000000000000001';
    this.roomId = 'room-000000000000000001';
    this.run = encodeRun(run);
    this.sentNs = TIMESTAMP_BASE + bounded(sentNs, INT64_MAX - TIMESTAMP_BASE + 1n, 'sentNs');
    this.seq = encodeSequence(stream, sequence);
    this.session = 'session-0000000000000001';
    this.x = -123456;
    this.y = 7890;
    this.z = 654321;
  }
}

class SmallMessage {
  constructor(displayName = 'AAAAAAAAAA', phase = '1', run = '123', seq = '456', stream = 0) {
    this.d = displayName;
    this.p = Number(bounded(phase, 2n, 'phase'));
    this.r = encodeRun(run);
    this.s = encodeSequence(stream, seq);
  }
}

// Both bench rows register and use this one Framework schema contract.
const itemProperties = {
  count: { type: 'int32' },
  id: { type: 'string' },
  slot: { type: 'int32' }
};
const itemSchema = {
  type: 'object',
  properties: itemProperties,
  required: Object.keys(itemProperties)
};
const gameProperties = {
  displayName: { type: 'string' },
  gold: { type: 'int64' },
  heading: { type: 'int32' },
  hp: { type: 'int64' },
  items: { type: 'array', items: itemSchema },
  level: { type: 'int64' },
  mp: { type: 'int64' },
  online: { type: 'boolean' },
  phase: { type: 'int64' },
  playerId: { type: 'string' },
  roomId: { type: 'string' },
  run: { type: 'int64' },
  sentNs: { type: 'int64' },
  seq: { type: 'int64' },
  session: { type: 'string' },
  x: { type: 'int32' },
  y: { type: 'int32' },
  z: { type: 'int32' }
};
const gameSchema = {
  type: 'object',
  properties: gameProperties,
  required: Object.keys(gameProperties)
};
const { ZLinkPacket } = require('@zlink-systems/framework');
const { readZLinkPacketJsonContract } = require('@zlink-systems/stream-wire/internal/json');
ZLinkPacket('BenchGameMessage', { payload: gameSchema, reply: gameSchema })(GameMessage);
const gameJsonContract = readZLinkPacketJsonContract('BenchGameMessage');
const smallProperties = {
  d: { type: 'string' },
  p: { type: 'int32' },
  r: { type: 'int64' },
  s: { type: 'int64' }
};
const smallSchema = { type: 'object', properties: smallProperties, required: Object.keys(smallProperties) };
ZLinkPacket('BenchSmallMessage', { payload: smallSchema, reply: smallSchema })(SmallMessage);
const smallJsonContract = readZLinkPacketJsonContract('BenchSmallMessage');

function itemCountForSize(payloadSize, implementation) {
  const count = ITEM_COUNTS[String(payloadSize)];
  if (count === undefined) {
    throw new RangeError(
      `${implementation} supports payload sizes 1024, 4096, and 65536; got ${payloadSize}`
    );
  }
  return count;
}

function createGameMessage(
  payloadSize,
  run = '123',
  phase = '1',
  sequence = '456',
  sentNs = 700_000_000_000_000_000n,
  implementation = 'Node JSON',
  stream = 0
) {
  const count = itemCountForSize(payloadSize, implementation);
  const value = new GameMessage(DISPLAY_NAMES[payloadSize], run, phase, sequence, sentNs, stream);
  for (let index = 0; index < count; index++) {
    const oneBased = index + 1;
    value.items.push(
      new GameItem((index % 9) + 1, `item-${String(oneBased).padStart(8, '0')}`, index % 32)
    );
  }
  return value;
}

function createLadderGameMessage(size, run, phase, sequence, sentNs, implementation, stream = 0) {
  if (size === 64) {
    // Keep the fixture's ten-character field width while carrying a 60-bit clock stamp.
    return new SmallMessage(encodeSmallTimestamp(sentNs), phase, run, sequence, stream);
  }
  return createGameMessage(size, run, phase, sequence, sentNs, implementation, stream);
}

const BASE64URL = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
const SMALL_TIMESTAMP_MASK = (1n << 60n) - 1n;

function encodeSmallTimestamp(sentNs) {
  let value = BigInt(sentNs) & SMALL_TIMESTAMP_MASK;
  let encoded = '';
  for (let index = 0; index < 10; index++) {
    encoded = BASE64URL[Number(value & 63n)] + encoded;
    value >>= 6n;
  }
  return encoded;
}

function gameMessageSentNs(message) {
  if (message.sentNs !== undefined) {
    if (message.sentNs < TIMESTAMP_BASE || message.sentNs > INT64_MAX) {
      throw new RangeError('JSON benchmark sentNs is out of range');
    }
    return message.sentNs - TIMESTAMP_BASE;
  }
  if (typeof message.d !== 'string' || !/^[A-Za-z0-9_-]{10}$/.test(message.d)) {
    throw new Error('invalid small JSON benchmark timestamp');
  }
  let value = 0n;
  for (const character of message.d) {
    value = (value << 6n) | BigInt(BASE64URL.indexOf(character));
  }
  return value;
}

function validateGameMessageStamp(value) {
  const run = value.run ?? value.r;
  const seq = value.seq ?? value.s;
  const phase = value.phase ?? value.p;
  if (typeof run !== 'bigint' || typeof seq !== 'bigint' ||
      run < RUN_BASE || run >= RUN_BASE + RUN_LIMIT ||
      seq < SEQ_BASE || seq >= SEQ_BASE + STREAM_LIMIT * STREAM_STRIDE ||
      (phase !== 0n && phase !== 1n && phase !== 0 && phase !== 1)) {
    throw new Error('invalid JSON benchmark stamp');
  }
}

function gameMessageElapsedNs(message, now, sentNs) {
  const elapsed = now - sentNs;
  return message.sentNs === undefined ? elapsed & SMALL_TIMESTAMP_MASK : elapsed;
}

function assertLadderGameMessageStamp(value, run, phase, sequence, size, implementation, stream = 0) {
  if (size !== 64) return assertGameMessageStamp(value, run, phase, sequence, size, implementation, stream);
  if (value?.r !== encodeRun(run) || value.p !== Number(bounded(phase, 2n, 'phase')) ||
      value.s !== encodeSequence(stream, sequence) || value.items !== undefined || value.sentNs !== undefined) {
    throw new Error('small JSON game message returned an invalid benchmark stamp');
  }
  gameMessageSentNs(value);
}

function assertGameMessageStamp(value, run, phase, sequence, payloadSize, implementation, stream = 0) {
  const expectedItems = itemCountForSize(payloadSize, implementation);
  if (
    value === null ||
    typeof value !== 'object' ||
    value.run !== encodeRun(run) ||
    value.phase !== bounded(phase, 2n, 'phase') ||
    value.seq !== encodeSequence(stream, sequence) ||
    value.items?.length !== expectedItems
  ) {
    throw new Error('JSON game message returned an invalid benchmark stamp');
  }
  gameMessageSentNs(value);
}

module.exports = {
  gameJsonContract,
  smallJsonContract,
  FIXTURE_PATH,
  fixture,
  GameItem,
  GameMessage,
  SmallMessage,
  itemCountForSize,
  createGameMessage,
  assertGameMessageStamp,
  createLadderGameMessage,
  gameMessageSentNs,
  gameMessageElapsedNs,
  validateGameMessageStamp,
  assertLadderGameMessageStamp
};
