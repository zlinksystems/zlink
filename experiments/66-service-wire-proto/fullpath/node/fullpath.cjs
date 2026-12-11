const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { performance } = require('node:perf_hooks');
const { proto, legacy, runtime, pilot, context } = require('./wire.cjs');

function check(ok, rule) { if (!ok) throw new Error(rule); }
const text = (s, min, max) => {
  const length = Buffer.byteLength(s);
  return length >= min && length <= max && !s.includes('\0') && !s.includes('\ufffd');
};
const rid = s => s.length > 0 && s.length <= 255;
// 64-bit values are bigint on both sides. The generated legacy codec and the runtime already produce bigint.
// protobufjs 8.8.1 static code decodes 64-bit fields only as Long (no BigInt reader), so the pass-4 side converts a
// Long once from its two 32-bit halves (no string round-trip), which is the cheapest protobufjs-supported route.
const number = value => {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') return BigInt(value);
  const bits = (BigInt(value.high >>> 0) << 32n) | BigInt(value.low >>> 0);
  return value.unsigned ? bits : BigInt.asIntN(64, bits);
};
const nz = v => {
  const n = number(v);
  return n > 0n && n <= 9223372036854775807n;
};
const small = (v, max) => v >= 0 && v <= max;
const nonzeroPair = (a, b) => number(a) !== 0n || number(b) !== 0n;
const logicalLength = v => number(v) <= 274877906944n;
const applicationVersion = v => number(v) >= 0n;
const terminalByFailure = [0, 102, 105, 107, 107, 105, 102, 107, 102, 102, 102, 102,
  104, 105, 102, 106, 104, 105, 106, 105, 105, 107, 106];
function terminalFailure(terminal, failure) {
  const t = terminal - 1, f = failure - 1;
  return [0, 101, 103, 108, 109, 110, 111, 112, 113].includes(t) ? f === 0 :
    (f === 33 || f === 34 ? 107 : f === 35 ? 105 : terminalByFailure[f]) === t;
}
function validateMetadata(value) {
  check(proto.MetadataFrame.encode(value).finish().length <= 1024 && value.items.length <= 255, 'metadata-frame');
  const keys = new Set();
  for (const item of value.items) {
    check(text(item.key, 1, 255), 'text8');
    check(Object.hasOwn(item, 'value') && text(item.value, 0, 1024), 'metadata-value');
    check(!keys.has(item.key), 'metadata-frame');
    keys.add(item.key);
  }
}
const rules = require('../.build/node/rules.cjs')({
  check, text, rid, nz, small, nonzeroPair, logicalLength, applicationVersion, terminalFailure, validateMetadata,
});

const commands = { 20: 'reply', 24: 'actorSend', 25: 'actorRequest', 28: 'actorJoin', 40: 'relocationPrepare' };
const cap = name => name[0].toUpperCase() + name.slice(1);
// Built once at load: the receive path must not allocate or look names up per record.
const commandNames = new Set(Object.values(commands));
const validators = new Map(Object.values(commands).map(name => [name, rules['validate' + cap(name)]]));
const unhex = hex => Buffer.from(hex, 'hex');
const rows = fs.readFileSync(path.join(__dirname, '../fixtures.tsv'), 'utf8').trim().split('\n').map(line => {
  // Column 7 is the raw application payload ('-' when the record has no payload frame). Pass 5 (O-17) sends it as
  // its own frame with the descriptor in the head; today's last frame is the application payload envelope.
  const [command, variant, frames, head, id, generation, raw] = line.split('\t');
  const today = frames.split(',').map(unhex);
  const payload = raw === '-' ? undefined : unhex(raw);
  return { command, variant, today, pass: payload === undefined ? [unhex(head)] : [unhex(head), payload],
    payload, todayPayload: today.length === 1 ? undefined : today.at(-1), id: unhex(id), generation: BigInt(generation) };
});

// Pass 5 reads the protobuf message fields; today reads the records the runtime receive path produces
// (decodeStatefulHeader, ActorJoin28 -> statefulActorJoinFromCanonical, decodeServiceRelocationControlRequest).
// Today-side routing ids are ZLinkOpaqueRoutingId objects (toBytes) or, for actorJoin, utf8 strings that are lossy
// for non-utf8 ids; for actorJoin the node bytes are taken from the canonical record kept in `raw`.
const ridBytes = r => typeof r === 'string' ? Buffer.from(r) : Buffer.from(r.toBytes());
// `node` is given when the caller already has the bytes (join today: taken from the canonical record, so the string route
// below must not run and be overwritten).
const actorFence = (a, today, node) => today ? {
  id: a.actor.actorId, generation: number(a.actor.generation),
  node: node ?? ridBytes(a.actor.nodeRid), nodeGeneration: number(a.targetNodeGeneration),
  authority: number(a.authorityOwnerGeneration), lease: number(a.ownerLeaseGeneration),
} : {
  id: a.actorId, generation: number(a.actorObjectGeneration),
  node: Buffer.from(a.targetNodeRid), nodeGeneration: number(a.targetNodeGeneration),
  authority: number(a.expectedAuthorityOwnerGeneration), lease: number(a.expectedOwnerLeaseGeneration),
};
const spotFence = (a, today, node) => today ? {
  id: a.spot.spotId, generation: number(a.spot.generation),
  node: node ?? ridBytes(a.targetNodeRid), nodeGeneration: number(a.targetNodeGeneration),
  authority: number(a.authorityOwnerGeneration), lease: number(a.ownerLeaseGeneration),
} : {
  id: a.spotId, generation: number(a.spotObjectGeneration),
  node: Buffer.from(a.targetNodeRid), nodeGeneration: number(a.targetNodeGeneration),
  authority: number(a.expectedAuthorityOwnerGeneration), lease: number(a.expectedOwnerLeaseGeneration),
};

// Port of statefulActorJoinFromCanonical (service-stateful-runtime.ts:7358-7383), the conversion the runtime applies
// right after decodeActorJoin28 (service-stateful-runtime.ts:2591-2593).
const routing = bytes => Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('utf8');
const joinFromCanonical = value => ({
  raw: value,
  correlation: value.correlation,
  actor: {
    actor: { actorId: value.actor.id, generation: value.actor.generation, nodeRid: routing(value.actor.targetNodeRid) },
    targetNodeGeneration: value.actor.targetNodeGeneration,
    authorityOwnerGeneration: value.actor.expectedAuthorityOwnerGeneration,
    ownerLeaseGeneration: value.actor.expectedOwnerLeaseGeneration,
  },
  entry: value.entry,
  target: {
    spot: { spotId: value.targetSpot.id, generation: value.targetSpot.generation },
    targetNodeRid: routing(value.targetSpot.targetNodeRid),
    targetNodeGeneration: value.targetSpot.targetNodeGeneration,
    authorityOwnerGeneration: value.targetSpot.expectedAuthorityOwnerGeneration,
    ownerLeaseGeneration: value.targetSpot.expectedOwnerLeaseGeneration,
  },
});

function receive(row, peer, today, frames = today ? row.today : row.pass) {
  const head = frames[0];
  let command, value, descriptor;
  const payload = frames[1];
  if (today) {
    // Runtime receive: raw-service-mesh-runtime.ts:1301-1321 decodeHeader, then processApplicationReceived ->
    // service-stateful-runtime.ts:2591-2615 (actorJoin: decodeActorJoin28 over the parts; other stateful commands:
    // decodeStatefulHeader(parts[0], payloadFrame) = generated decodeActorSend/RequestCommand incl. payload envelope).
    check(head.length >= 5 && head[0] === 90 && head[1] === 77 && head[2] === 1, 'header');
    command = commands[head[3]];
    check(command !== undefined, 'ServiceRecord');
    switch (command) {
      case 'actorSend':
      case 'actorRequest':
        value = runtime.stateful.decodeStatefulHeader(head, payload);
        break;
      case 'actorJoin':
        value = joinFromCanonical(pilot.decodeActorJoin28(frames));
        // The decode above already produced the envelope fields; they are the consumer's packet name / content type.
        if (value.raw.payload) descriptor = [value.raw.payload.packetName, value.raw.payload.contentType];
        break;
      case 'reply':
        // Reply completion: service-stateful-runtime.ts:5837-5838 decodeStatefulReply + decodeApplicationPayload (copy).
        value = runtime.stateful.decodeStatefulReply(head, 3n, 'actorRequest', frames.length >= 2);
        if (payload !== undefined) {
          const decoded = runtime.m6a.decodeApplicationPayload(payload);
          descriptor = [decoded.packetName, decoded.contentType];
        }
        break;
      case 'relocationPrepare':
        // host/service-relocation-host-runtime.ts:1207 decodeServiceRelocationControlRequest(payload).
        value = runtime.relocation.decodeServiceRelocationControlRequest(head);
        break;
    }
  } else {
    const record = proto.ServiceRecord.decode(head);
    command = record.command;
    check(commandNames.has(command), 'ServiceRecord');
    check(frames.length <= 2 && (command !== 'relocationPrepare' || frames.length === 1)
      && (!(command === 'actorSend' || command === 'actorRequest') || frames.length === 2), command);
    value = record[command];
    // Pass 5: no envelope exists. The head carries payload_descriptor and the validator checks
    // "descriptor present <=> payload frame present"; the payload frame stays the original owned bytes.
    validators.get(command)(value, payload !== undefined);
    // The consumer reads the descriptor for the same commands whose today receive result carries it (join, reply).
    if ((command === 'actorJoin' || command === 'reply') && value.payloadDescriptor) {
      descriptor = [value.payloadDescriptor.packetName, value.payloadDescriptor.contentType];
    }
  }
  let correlation = value.correlation === undefined ? 0n : number(value.correlation);
  let primary, secondary, high = 0n, low = 0n, attempt = 0n;
  const matches = (id, generation) => (Buffer.isBuffer(id) ? id : typeof id === 'object' && id.toBytes ? Buffer.from(id.toBytes()) : Buffer.from(id)).equals(peer.id) && number(generation) === peer.generation;
  switch (command) {
    case 'actorSend':
    case 'actorRequest':
      primary = actorFence(today ? value.target : value.targetActor, today);
      check(matches(primary.node, primary.nodeGeneration), 'target-node-fence');
      high = number(value.operation.high);
      low = number(value.operation.low);
      break;
    case 'actorJoin':
      primary = actorFence(value.actor, today, today ? Buffer.from(value.raw.actor.targetNodeRid) : undefined);
      secondary = spotFence(today ? value.target : value.targetSpot, today,
        today ? Buffer.from(value.raw.targetSpot.targetNodeRid) : undefined);
      check(matches(primary.node, primary.nodeGeneration), 'admitted-source-fence');
      break;
    case 'relocationPrepare': {
      const { sourceNodeRid, sourceNodeGeneration, coordinator, target, initiatorRole } = value;
      const targetRid = today ? target.nodeRid : target.targetNodeRid;
      const targetGeneration = today ? target.nodeGeneration : target.targetNodeGeneration;
      const coordRid = today ? coordinator.nodeRid : coordinator.coordinatorNodeRid;
      const coordGeneration = today ? coordinator.nodeGeneration : coordinator.coordinatorNodeGeneration;
      const source = initiatorRole === 3 || initiatorRole === 'target'
        ? [targetRid, targetGeneration]
        : initiatorRole === 4 || initiatorRole === 'coordinator'
          ? [coordRid, coordGeneration]
          : [sourceNodeRid, sourceNodeGeneration];
      check(matches(...source), 'admitted-source-fence');
      const object = value.object;
      if (today) {
        primary = { id: object.actorId ?? object.spotId, generation: number(object.objectGeneration),
          node: ridBytes(targetRid), nodeGeneration: number(targetGeneration),
          authority: number(object.expectedAuthorityOwnerGeneration ?? 0),
          lease: number(target.ownerLeaseGeneration) };
        secondary = { id: coordinator.ownerId, generation: number(coordinator.leaseGeneration),
          node: ridBytes(coordRid), nodeGeneration: number(coordGeneration), authority: 0n, lease: 0n };
      } else {
        const identity = object.case_1 ?? object.case_2 ?? object.case_3;
        primary = { id: identity.actorId ?? identity.spotId,
          generation: number(identity.actorObjectGeneration ?? identity.spotObjectGeneration ?? identity.objectGeneration),
          node: Buffer.from(targetRid), nodeGeneration: number(targetGeneration),
          authority: number(identity.expectedAuthorityOwnerGeneration ?? 0),
          lease: number(target.targetOwnerLeaseGeneration) };
        secondary = { id: coordinator.coordinatorOwnerId, generation: number(coordinator.coordinatorLeaseGeneration),
          node: Buffer.from(coordRid), nodeGeneration: number(coordGeneration), authority: 0n, lease: 0n };
      }
      high = number(value.relocation.high);
      low = number(value.relocation.low);
      attempt = number(value.targetAttemptGeneration);
      break;
    }
    case 'reply': {
      check(correlation === 3n, 'reply-correlation');
      const success = today ? value.terminalResult === 0 : value.terminalResult === 1;
      check(success === (payload !== undefined), 'reply-payload');
      high = BigInt(today ? value.terminalResult : value.terminalResult - 1);
      low = BigInt(today ? value.failureCode : value.failureCode - 1);
    }
  }
  return { command, correlation, primary, secondary, high, low, attempt, payload, descriptor, connection: peer.serial };
}

function peers(row, count) {
  return Array.from({ length: count }, (_, serial) => ({ id: row.id, generation: row.generation, serial }));
}
// payloadLength: the owned payload frame length (today: envelope frame, pass 5: raw bytes). The correctness runs pass
// the raw length for both sides so that the two checksums are comparable; the measured runs use the frame length.
function touch(record, payloadLength = record.payload?.length ?? 0) {
  let hash = Number(BigInt.asUintN(32, record.correlation ^ record.high ^ record.low ^ record.attempt))
    ^ record.connection ^ record.command.length ^ payloadLength;
  if (record.descriptor) hash ^= record.descriptor[0].length ^ record.descriptor[1].length
    ^ record.descriptor[0].charCodeAt(0) ^ record.descriptor[1].charCodeAt(0);
  for (const fence of [record.primary, record.secondary]) {
    if (fence) hash ^= fence.id.length ^ fence.id.charCodeAt(0) ^ fence.node[0]
      ^ Number(BigInt.asUintN(32, fence.generation ^ fence.nodeGeneration ^ fence.authority ^ fence.lease));
  }
  return hash;
}

async function mailbox(row, today, count, iterations, measure, normalize = false) {
  const admitted = peers(row, count);
  const queue = Array(256);
  let offered = 0, consumed = 0, checksum = 0;
  const start = measure ? performance.now() : 0;
  await new Promise((resolve, reject) => {
    function produce() {
      try {
        const end = Math.min(offered + queue.length, iterations);
        for (; offered < end; offered++) queue[offered % queue.length] =
          receive(row, admitted[offered % count], today);
        queueMicrotask(drain);
      } catch (error) { reject(error); }
    }
    function drain() {
      for (; consumed < offered; consumed++) {
        const slot = consumed % queue.length;
        checksum = (checksum + (normalize ? touch(queue[slot], row.payload?.length ?? 0) : touch(queue[slot]))) | 0;
        queue[slot] = undefined;
      }
      if (consumed === iterations) resolve();
      else queueMicrotask(produce);
    }
    queueMicrotask(produce);
  });
  if (measure) {
    const elapsed = performance.now() - start;
    console.log(row.command, row.variant, today ? 'today' : 'pass5', count,
      (iterations * 1000 / elapsed).toFixed(2), (elapsed * 1000 / iterations).toFixed(4), checksum);
  }
  return checksum;
}

async function main() {
  const [mode, connections, iterations, order] = process.argv.slice(2);
  if (mode === '--measure') {
    for (const row of rows) {
      for (const today of order === 'pass5-first' ? [false, true] : [true, false]) {
        await mailbox(row, today, +connections, Math.min(+iterations, 10000), false);
        await mailbox(row, today, +connections, +iterations, true);
      }
    }
    return;
  }
  assert.equal(mode, undefined);
  for (const row of rows) {
    const [peer] = peers(row, 1);
    const strip = ({ payload, ...rest }) => rest;
    assert.deepEqual(strip(receive(row, peer, true)), strip(receive(row, peer, false)));
    assert.equal(receive(row, peer, false).payload, row.payload);
    assert.equal(receive(row, peer, true).payload, row.todayPayload);
    assert.equal(receive(row, peer, true).descriptor?.length, receive(row, peer, false).descriptor?.length);
    const current = legacy['decode' + cap(row.command) + 'Command'](row.today, context);
    assert.deepEqual(legacy['encode' + cap(row.command) + 'Command'](current, context).map(Buffer.from), row.today);
    const pass = proto.ServiceRecord.decode(row.pass[0]);
    assert.deepEqual(Buffer.from(proto.ServiceRecord.encode(pass).finish()), row.pass[0]);
    for (const count of [1, 4]) {
      assert.equal(await mailbox(row, true, count, 513, false, true), await mailbox(row, false, count, 513, false, true));
    }
    console.log('round-trip', row.command, row.variant);
  }
  for (const [index, hex, rule, payload] of negativeRows()) {
    const row = rows[index];
    const [peer] = peers(row, 1);
    const frames = payload === '1' ? [unhex(hex), row.payload] : [unhex(hex)];
    assert.throws(() => receive(row, peer, false, frames), { message: rule });
    console.log('reject', rule);
  }
}
function negativeRows() {
  return fs.readFileSync(path.join(__dirname, '../invalid.tsv'), 'utf8').trim().split('\n').map(line => line.split('\t'));
}

module.exports = { rows, proto };
if (require.main === module) main().catch(error => { process.stderr.write(error.stack + '\n'); process.exitCode = 1; });
