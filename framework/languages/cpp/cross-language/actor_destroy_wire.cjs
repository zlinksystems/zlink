/* SPDX-License-Identifier: Elastic-2.0 */

// Observes this cell's ZMP transports and holds A's Framework ADMIT when requested.

const { once } = require('node:events');
const fs = require('node:fs');
const net = require('node:net');
const path = require('node:path');
const { pipeline } = require('node:stream/promises');
const { setTimeout: delay } = require('node:timers/promises');

const foundation = '../../node/packages/framework/dist/runtime/foundation';
const { serviceRecordCommand, serviceRecordCorrelation } = require(
  `${foundation}/route-mesh-service-wire.js`
);
const { decodeServiceWireEnvelope, encodeServiceWireFields, parseServiceWireMessage } = require(
  `${foundation}/service-wire-protobuf.js`
);
const { decodeStatefulHeader, encodeActorDestroyHeader, encodeStatefulReply } = require(
  `${foundation}/service-stateful-wire-codec.js`
);

const COMMAND_ADMIT = 2;
const COMMAND_REPLY = 20;
const COMMAND_ACTOR_DESTROY = 27;

const ZMP_MAGIC = 0x5a;
const ZMP_VERSION = 1;
const ZMP_HEADER_BYTES = 8;
const ZMP_SEQUENCE_BYTES = 8;
const ZMP_MORE = 0x01;
const ZMP_CORE_FLAGS = 0x1e;
const ZMP_DATA = 0;
const ZMP_REQUEST = 1;
const ZMP_ERROR_REPLY = 3;

const ROLES = ['owner', 'caller'];

function peerOf(role) {
  return role === 'owner' ? 'caller' : 'owner';
}

async function* readFrames(source, mayBeCut) {
  let buffer = Buffer.alloc(0);
  for await (const chunk of source) {
    buffer = buffer.length === 0 ? chunk : Buffer.concat([buffer, chunk]);
    while (buffer.length >= ZMP_HEADER_BYTES) {
      const kind = buffer[3];
      if (buffer[0] !== ZMP_MAGIC || buffer[1] !== ZMP_VERSION || kind > ZMP_ERROR_REPLY) {
        throw new Error('invalid ZMP header');
      }
      const bodyStart = ZMP_HEADER_BYTES + (kind === ZMP_DATA ? 0 : ZMP_SEQUENCE_BYTES);
      const end = bodyStart + buffer.readUInt32BE(4);
      if (buffer.length < end) break;
      yield {
        bytes: buffer.subarray(0, end),
        flags: buffer[2],
        kind,
        sequence: buffer.toString('hex', ZMP_HEADER_BYTES, bodyStart),
        body: buffer.subarray(bodyStart, end)
      };
      buffer = buffer.subarray(end);
    }
  }
  if (buffer.length > 0 && !mayBeCut) throw new Error('truncated ZMP frame');
}

// A RouteMesh connection carries one service record per message. Core adds two messages
// of its own: the empty connection probe and the errno of an error reply.
function isCoreMessage([first, ...rest]) {
  return (
    first.kind === ZMP_ERROR_REPLY ||
    (first.kind === ZMP_DATA && rest.length === 0 && first.body.length === 0)
  );
}

// The record validator needs the original request to accept a reply, and an observer does
// not have it. Parsing is enough to identify the command and read its fields.
function decodeRecord(message) {
  const { head, payload } = decodeServiceWireEnvelope(message.map(({ body }) => body));
  const value = parseServiceWireMessage('ServiceRecord', head);
  const command = serviceRecordCommand(value);
  if (command === undefined) throw new Error('service record has no known command');
  return { command, value, payload };
}

class Observer {
  #record;
  #allowFile;
  #framesMayBeCut;
  #admitForwarded = false;
  #destroys = new Set();
  // Core allocates sequences per socket, and a ROUTER pair replies on its other connection.
  #requests = new Map();

  constructor(record, allowFile, framesMayBeCut = false) {
    this.#record = record;
    this.#allowFile = allowFile;
    this.#framesMayBeCut = framesMayBeCut;
  }

  observe(source, message) {
    const { command, value, payload } = decodeRecord(message);
    const peer = peerOf(source);
    const { kind, sequence } = message[0];
    if (kind === ZMP_REQUEST) this.#requests.set(`${source}:${sequence}`, command);
    if (command === COMMAND_ACTOR_DESTROY) {
      const { correlation, actor: fence } = decodeStatefulHeader(value);
      this.#destroys.add(`${source}:${correlation}`);
      this.#record(source, 'command27Sent', {
        payloadBytes: payload.length,
        transportKind: kind,
        correlation,
        actorId: fence.actor.actorId,
        generation: fence.actor.generation,
        owner: fence.actor.nodeRid,
        nodeGeneration: fence.targetNodeGeneration,
        ownerGeneration: fence.authorityOwnerGeneration,
        leaseGeneration: fence.ownerLeaseGeneration
      });
    }
    if (command === COMMAND_REPLY) {
      // Other request families may reuse the same Framework correlation. Core's
      // sequence identifies their native replies.
      const repliedTo = this.#requests.get(`${peer}:${sequence}`);
      const correlation = serviceRecordCorrelation(value);
      if (
        (repliedTo === undefined || repliedTo === COMMAND_ACTOR_DESTROY) &&
        this.#destroys.has(`${peer}:${correlation}`)
      ) {
        this.#record(peer, 'command27Reply', { correlation });
      }
    }
    return command;
  }

  async #holdAdmission(connection, signal) {
    if (!fs.existsSync(this.#allowFile)) {
      this.#record('caller', 'admissionHeld', {
        connection,
        sender: 'actor-destroy-owner',
        action: 'hold',
        reason: 'admissionCheck'
      });
      try {
        while (!fs.existsSync(this.#allowFile)) await delay(10, undefined, { signal });
      } catch (error) {
        this.#record('caller', 'admissionDisconnected', { connection });
        throw error;
      }
    }
    if (!this.#admitForwarded) {
      this.#admitForwarded = true;
      this.#record('caller', 'admissionAllowed');
    }
  }

  async *relay(input, source, connection, signal) {
    let message = [];
    for await (const frame of readFrames(input, this.#framesMayBeCut)) {
      if (frame.flags & ZMP_CORE_FLAGS) {
        yield frame.bytes;
        continue;
      }
      message.push(frame);
      if (frame.flags & ZMP_MORE) continue;
      if (
        !isCoreMessage(message) &&
        this.observe(source, message) === COMMAND_ADMIT &&
        source === 'owner' &&
        this.#allowFile !== undefined
      ) {
        await this.#holdAdmission(connection, signal);
      }
      yield Buffer.concat(message.map(({ bytes }) => bytes));
      message = [];
    }
  }
}

// No scenario makes the nodes exchange a command 20, so "no reply to command 27" alone
// would also pass for an observer that cannot see one.
function recognizesDestroyReply() {
  const recorded = [];
  const observer = new Observer((role, event) => recorded.push(`${role}:${event}`));
  const message = (head) => [
    { kind: ZMP_DATA, sequence: '', body: encodeServiceWireFields([head])[0] }
  ];
  const actor = { actorId: 'actor', generation: 1n, nodeRid: 'owner' };
  const fence = {
    actor,
    targetNodeGeneration: 1n,
    authorityOwnerGeneration: 1n,
    ownerLeaseGeneration: 1n
  };
  observer.observe('caller', message(encodeActorDestroyHeader(1n, fence)));
  observer.observe('owner', message(encodeStatefulReply(1n, 0, 0)));
  return recorded.join() === 'caller:command27Sent,caller:command27Reply';
}

// Hosts close and drop their connections on teardown.
function isConnectionEnd({ code }) {
  return (
    ['ECONNRESET', 'ECONNABORTED', 'EPIPE', 'ABORT_ERR'].includes(code) ||
    String(code).startsWith('ERR_STREAM_')
  );
}

async function main([root, runId, scenario, ownerPort, callerPort, control]) {
  const record = (role, event, fields = {}) => {
    const timeUs = Math.trunc((performance.timeOrigin + performance.now()) * 1000);
    const line = Object.entries({ run: runId, event, timeUs, ...fields })
      .map(([key, value]) => `|${key}=${encodeURIComponent(value)}`)
      .join('');
    fs.appendFileSync(path.join(root, `${runId}.${role}.wire`), `actor-destroy${line}\n`);
  };
  const observer = new Observer(
    record,
    scenario === 'admissionCheck' ? path.join(control, `${runId}.caller.admission`) : undefined,
    // Scenario d kills the owner, possibly in the middle of a frame.
    scenario === 'd'
  );
  let connections = 0;

  const forward = async (inbound, destination, port) => {
    const upstream = net.connect({ port, host: '127.0.0.2', noDelay: true });
    // The relays report errors; without a listener one outside their lifetime ends the process.
    for (const socket of [inbound, upstream]) socket.on('error', () => {});
    try {
      await once(upstream, 'connect');
    } catch {
      // Peers may connect before the destination listener starts.
      inbound.destroy();
      return;
    }
    connections += 1;
    const connection = connections;
    const ended = new AbortController();
    const { signal } = ended;
    const relay = (from, source, to) =>
      pipeline(from, (input) => observer.relay(input, source, connection, signal), to, { signal });
    const relays = [
      relay(inbound, peerOf(destination), upstream),
      relay(upstream, destination, inbound)
    ];
    await Promise.race(relays).catch(() => {});
    ended.abort();
    inbound.destroy();
    upstream.destroy();
    // One failure ends both relays, because they share the two sockets.
    const reasons = (await Promise.allSettled(relays)).map(({ reason }) => reason);
    for (const reason of new Set(reasons)) {
      if (reason !== undefined && !isConnectionEnd(reason)) {
        const message = [reason, reason.cause].filter(Boolean).map((error) => error.message);
        // The stage waits on one host at a time, and either may be the one that stops here.
        for (const role of ROLES) record(role, 'error', { message: `wire: ${message.join(' ')}` });
      }
    }
  };

  const ports = { owner: Number(ownerPort), caller: Number(callerPort) };
  for (const role of ROLES) {
    const server = net.createServer({ noDelay: true }, (inbound) => forward(inbound, role, ports[role]));
    server.listen(ports[role], '127.0.0.1');
    await once(server, 'listening');
  }
  const replyRecognized = recognizesDestroyReply();
  for (const role of ROLES) {
    record(role, 'wireObserved');
    if (replyRecognized) record(role, 'replyRecognized');
  }
  fs.writeFileSync(path.join(root, `${runId}.wire.ready`), '');
}

if (require.main === module) main(process.argv.slice(2));
