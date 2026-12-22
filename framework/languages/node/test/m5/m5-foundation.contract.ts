import assert from 'node:assert/strict';
import { test } from 'node:test';

import { ZLinkNodeRawBindingPort } from '../../packages/framework/src/runtime/backend/node/node-raw-binding-port';
import { EventLoopResourceStack } from '../../packages/framework/src/runtime/foundation/event-loop-resources';
import {
  OperationCancelledError,
  OperationRegistry,
  OperationTimeoutError,
  type OperationClock
} from '../../packages/framework/src/runtime/foundation/operation-registry';
import {
  decodeServiceWireRecord,
  encodeServiceWireFields,
  encodeServiceRecord,
  ServiceWireParseError,
  ServiceWireValidationError
} from '../../packages/framework/src/runtime/foundation/service-wire-protobuf';

test('transport gateway uses only the public binding package and retains received bytes', async () => {
  const host = new ZLinkNodeRawBindingPort().createHost();
  const router = host.createRouter();
  const dealer = host.createDealer();
  const endpoint = `inproc://m5-foundation-${process.pid}-${Date.now()}`;
  try {
    router.bind(endpoint);
    dealer.setRoutingId('m5-dealer');
    dealer.connect(endpoint);
    await dealer.send([Buffer.from('foundation')]);
    const received = await pollReceive(() => router.receive(true));
    assert.equal(received.sourceRid, 'm5-dealer');
    assert.deepEqual(
      received.parts.map((part) => part.toString()),
      ['foundation']
    );
  } finally {
    host.close();
  }
});

test('liveness records retain their protobuf command and reject invalid frames', () => {
  const canonical = [
    ['livenessProbe', '2a020801'],
    ['livenessAck', '32020801']
  ] as const;
  for (const [command, hex] of canonical) {
    const head = Buffer.from(hex, 'hex');
    const [frame] = encodeServiceWireFields([head]);
    const { value } = decodeServiceWireRecord([frame]);
    assert.equal(value.command, command);
    assert.deepEqual(value[command], { probeId: 1n });
    assert.deepEqual(encodeServiceRecord(command, { probeId: 1n }), head);
    assert.throws(() => decodeServiceWireRecord([frame, Buffer.alloc(0)]), ServiceWireParseError);
    assert.throws(() => decodeServiceWireRecord([frame.subarray(0, -1)]), ServiceWireParseError);
  }
  assert.throws(
    () => decodeServiceWireRecord(encodeServiceWireFields([Buffer.from('2a00', 'hex')])),
    ServiceWireValidationError
  );
});

class ManualClock implements OperationClock {
  private timeMs = 0;
  now(): number {
    return this.timeMs;
  }
  advance(delayMs: number): number {
    this.timeMs += delayMs;
    return this.timeMs;
  }
}

test('Promise completion is terminal once across reply, timeout, and shutdown', async () => {
  const clock = new ManualClock();
  const operations = new OperationRegistry<string>(clock);
  const completed = operations.register(100);
  assert.equal(operations.complete(completed.id, 'reply'), true);
  operations.expire(clock.advance(100), clock.now() + 1);
  assert.equal(operations.complete(completed.id, 'late'), false);
  assert.equal(await completed.promise, 'reply');

  const timedOut = operations.register(100);
  operations.expire(clock.advance(100), clock.now() + 1);
  await assert.rejects(timedOut.promise, OperationTimeoutError);
  assert.equal(operations.cancel(timedOut.id), false);

  const cancelled = operations.register(100);
  operations.close();
  await assert.rejects(cancelled.promise, OperationCancelledError);
  assert.equal(operations.size, 0);
});

test('operation registry registers more than the former completion cap before transport submit', async () => {
  const clock = new ManualClock();
  const operations = new OperationRegistry<string>(clock);
  const pending = Array.from({ length: 4_097 }, () => operations.register(100, 'sender'));
  assert.equal(operations.size, 4_097);
  for (const entry of pending) assert.equal(operations.complete(entry.id, 'reply'), true);
  assert.deepEqual(
    await Promise.all(pending.map((entry) => entry.promise)),
    Array(4_097).fill('reply')
  );
  assert.equal(operations.size, 0);
});

test('event-loop resources close in reverse once', async () => {
  const order: string[] = [];
  const resources = new EventLoopResourceStack();
  resources.own({ close: () => void order.push('first') });
  resources.own({ close: async () => void order.push('second') });
  await Promise.all([resources.close(), resources.close()]);
  assert.deepEqual(order, ['second', 'first']);
  assert.throws(() => resources.own({ close() {} }), /closing/);
});

async function pollReceive<T>(receive: () => T | undefined): Promise<T> {
  const deadline = Date.now() + 1_000;
  while (Date.now() < deadline) {
    const value = receive();
    if (value !== undefined) return value;
    await new Promise((resolve) => setImmediate(resolve));
  }
  throw new Error('Timed out waiting for raw transport input.');
}
