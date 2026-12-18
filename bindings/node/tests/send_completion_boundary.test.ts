// SPDX-License-Identifier: MPL-2.0

'use strict';

import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { constants } from 'node:os';
import path from 'node:path';
import { Worker } from 'node:worker_threads';

const addonPath = path.resolve(__dirname, '../../build/Release/zlink.node');
const native = require(addonPath) as Record<string, (...args: any[]) => any>;
const zlink = require('@zlink-systems/zlink');
const { allocateReceiveBuffers } = require('../../dist/zlink/runtime/buffers/message_conversion');
const { createNativeCompletion } = require('../../dist/zlink/runtime/messaging/native_completion');

let sequence = 0;

function endpoint(label: string): string {
  return `inproc://node-completion-boundary-${label}-${process.pid}-${++sequence}`;
}

function drainCompletions(socket: { _native: unknown }): ReturnType<typeof createNativeCompletion>[] {
  const records: ReturnType<typeof createNativeCompletion>[] = [];
  const count = native.socketCompletionDrain(
    socket._native, allocateReceiveBuffers, (...args: Parameters<typeof createNativeCompletion>) => {
      records.push(createNativeCompletion(...args));
      return socket._native;
    }
  );
  assert.equal(count, records.length);
  return records;
}

test('native completion drain closes an unclaimed late completion exactly once', async () => {
  native.testCompletionCloseCount(true);
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  router.bind('inproc://late-completion-cleanup');
  dealer.connect('inproc://late-completion-cleanup');
  try {
    const requestTimeoutMs = 1_000;
    const submitted = native.socketSubmitRequest(
      dealer._native,
      null,
      Buffer.from('late'),
      requestTimeoutMs,
      zlink.SendFlags.DontWait,
      999n
    );
    assert.equal(submitted.result, zlink.SubmitResult.Ok);
    assert.notEqual(submitted.completionId, 0n);
    const request = new zlink.Received();
    assert.equal(router.recv(request), true);
    request.reply().message('ignored').submit();

    // The completion is due by the request's own timeout at the latest; a fixed
    // number of loop turns missed it on a loaded host.
    let completion = null;
    const deadline = performance.now() + requestTimeoutMs;
    while (!completion && performance.now() < deadline) {
      const records = drainCompletions(dealer);
      assert.ok(records.length <= 1);
      completion = records[0] ?? null;
      if (!completion) await new Promise((resolve) => setImmediate(resolve));
    }
    assert.ok(completion);
    assert.equal(completion.userContext, 999n);
    assert.equal(native.testCompletionCloseCount(false), 1n);
    assert.equal(drainCompletions(dealer).length, 0);
    assert.equal(native.testCompletionCloseCount(false), 1n);
    const worker = new Worker(`
      const { parentPort, workerData } = require('node:worker_threads');
      parentPort.postMessage(require(workerData).testCompletionCloseCount(false));
    `, { eval: true, workerData: addonPath });
    const [workerCount] = await once(worker, 'message');
    assert.equal(workerCount, 0n, 'a separate Node thread has not closed a completion');
    request.close();
  } finally {
    dealer.close(); router.close(); context.close();
  }
});

async function withQueuedReplies(
  count: number, run: (dealer: { _native: unknown; close(): void }) => void | Promise<void>,
  replyParts = ['reply']
): Promise<void> {
  const context = zlink.createContext();
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const request = new zlink.Received();
  const address = endpoint('queued-replies');
  try {
    router.bind(address);
    dealer.connect(address);
    for (let token = 1; token <= count; ++token) {
      const submitted = native.socketSubmitRequest(
        dealer._native, null, Buffer.from('request'), 1000,
        zlink.SendFlags.DontWait, BigInt(token));
      assert.equal(submitted.result, zlink.SubmitResult.Ok);
      assert.equal(router.recv(request), true);
      const reply = request.reply();
      for (const part of replyParts) reply.message(part);
      reply.submit();
    }
    native.testCompletionCloseCount(true);
    await run(dealer);
  } finally {
    request.close();
    dealer.close();
    router.close();
    context.close();
  }
}

test('native completion projects all reply Buffers with one allocator call', async () => {
  for (const parts of [['body', ''], Array.from({ length: 12 }, (_, index) => String(index))]) {
    await withQueuedReplies(1, async dealer => {
      let allocations = 0;
      let processed = 0;
      const deadline = performance.now() + 1000;
      do {
        processed = native.socketCompletionDrain(
          dealer._native,
          (...args: unknown[]) => {
            allocations += 1;
            return allocateReceiveBuffers(...args);
          },
          (...args: Parameters<typeof createNativeCompletion>) => {
            const record = createNativeCompletion(...args);
            assert.deepEqual(record.parts?.map((part: Buffer) => part.toString()), parts);
            return dealer._native;
          }
        );
        if (!processed) await new Promise(resolve => setImmediate(resolve));
      } while (!processed && performance.now() < deadline);
      assert.equal(processed, 1);
      assert.equal(allocations, 1, `allocator invocations for ${parts.length} parts`);
    }, parts);
  }
});

test('native drain closes the failing capture record and leaves later records queued', async () => {
  await withQueuedReplies(3, dealer => {
    const tokens: bigint[] = [];
    const failure = new Error('capture failed');
    assert.throws(() => native.socketCompletionDrain(
      dealer._native, allocateReceiveBuffers, (_kind: number, _id: bigint, token: bigint) => {
        tokens.push(token);
        assert.equal(native.testCompletionCloseCount(false), BigInt(tokens.length));
        if (token === 2n) throw failure;
        return dealer._native;
      }
    ), (error: unknown) => error === failure);
    assert.deepEqual(tokens, [1n, 2n]);
    assert.equal(native.testCompletionCloseCount(false), 2n);

    assert.equal(native.socketCompletionDrain(
      dealer._native, allocateReceiveBuffers, (_kind: number, _id: bigint, token: bigint) => {
        tokens.push(token);
        return dealer._native;
      }
    ), 1);
    assert.deepEqual(tokens, [1n, 2n, 3n]);
    assert.equal(native.testCompletionCloseCount(false), 3n);
  });
});

test('native drain reports the invalid handle when capture closes its socket', async () => {
  await withQueuedReplies(2, dealer => {
    const tokens: bigint[] = [];
    assert.throws(() => native.socketCompletionDrain(
      dealer._native, allocateReceiveBuffers, (_kind: number, _id: bigint, token: bigint) => {
        tokens.push(token);
        assert.equal(native.testCompletionCloseCount(false), 1n);
        dealer.close();
        assert.equal(dealer._native, null);
        return dealer._native;
      }
    ), {
      nativeResult: zlink.RecvResult.InvalidHandle,
      nativeErrno: constants.errno.EFAULT
    });
    assert.deepEqual(tokens, [1n]);
    assert.equal(native.testCompletionCloseCount(false), 1n);
  });
});

test('completion boundary exposes pull records without registered completion handlers', () => {
  for (const name of [
    'socketSubmitSend',
    'socketSubmitRequest',
    'socketRequestSync',
    'socketCompletionDrain',
  ]) assert.equal(typeof native[name], 'function', name);
  assert.equal(native.socketSendCompletionHandler, undefined);
  assert.equal(native.socketRequestCompletionHandler, undefined);
});

test('DONTWAIT routed HWM refusal preserves token and re-delivers to the same peer', () => {
  const context = zlink.createContext();
  context.options.autoHwmEnabled = false;
  const router = zlink.createRouterSocket(context);
  const dealer = zlink.createDealerSocket(context);
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(1);
  const peer = zlink.RoutingId.from('node-native-writable-peer');
  const peerBytes = peer.toBytes();
  const userContext = 0xB79n;
  let blockedPayload: Buffer | null = null;
  let waitToken = 0n;
  let accepted = 0;

  try {
    router.options.linger = 0;
    dealer.options.linger = 0;
    router.options.immediate = true;
    router.options.mandatory = true;
    router.options.sendHwm = 512n;
    dealer.options.recvHwm = 512n;
    dealer.setRoutingId(peer);
    const address = endpoint('writable');
    router.bind(address);
    dealer.connect(address);

    dealer.send().message('route-ready').submit_sync();
    const routeReady = new zlink.Received();
    assert.equal(router.recv(routeReady), true);
    assert.ok(routeReady.routingId?.equals(peer));
    routeReady.close();

    // POLLOUT is a WRITABLE-token wake, not a connection-ready signal.
    poller.add(router, [zlink.PollEventFlag.PollOut], 79);
    assert.equal(poller.wait(events, 0), 0);

    for (; accepted < 512; accepted += 1) {
      const payload = Buffer.alloc(64, 0x68);
      payload.writeUInt32LE(accepted, 0);
      const submitted = native.socketSubmitSend(
        router._native,
        payload,
        peerBytes,
        zlink.SendFlags.DontWait,
        userContext
      );
      if (submitted.result === zlink.SubmitResult.Backpressured) {
        assert.equal(submitted.nativeErrno, 11);
        assert.notEqual(submitted.completionId, 0n);
        blockedPayload = payload;
        waitToken = submitted.completionId;
        break;
      }
      assert.equal(submitted.result, zlink.SubmitResult.Ok);
      assert.equal(submitted.nativeErrno, 0);
      assert.equal(submitted.completionId, 0n);
    }

    assert.ok(accepted > 0 && accepted < 512,
      'routed DONTWAIT send must reach physical HWM');
    assert.ok(blockedPayload);
    assert.equal(drainCompletions(router).length, 0);
    assert.equal(poller.wait(events, 0), 0,
      'the HWM-full socket must not remain writable');

    for (let index = 0; index < accepted; index += 1) {
      const received = new zlink.Received();
      assert.equal(dealer.recv(received), true);
      received.close();
    }

    assert.equal(poller.wait(events, 5_000), 1);
    assert.equal(events.slot(0), 79);
    assert.equal(events.hasEvent(0, zlink.PollEventFlag.PollOut), true);
    const writableRecords = drainCompletions(router);
    assert.equal(writableRecords.length, 1);
    const [writable] = writableRecords;
    assert.ok(writable);
    assert.equal(writable.kind, zlink.CompletionKind.Writable);
    assert.equal(writable.completionId, waitToken);
    assert.equal(writable.userContext, userContext);
    assert.equal(writable.sendResult, zlink.SubmitResult.Ok);
    assert.equal(writable.terminalErrno, 0);
    assert.equal(drainCompletions(router).length, 0);

    const retried = native.socketSubmitSend(
      router._native,
      blockedPayload,
      peerBytes,
      zlink.SendFlags.DontWait,
      userContext
    );
    assert.equal(retried.result, zlink.SubmitResult.Ok);
    assert.equal(retried.nativeErrno, 0);
    assert.equal(retried.completionId, 0n);

    const receivedRetry = new zlink.Received();
    assert.equal(dealer.recv(receivedRetry), true);
    assert.deepEqual(receivedRetry.singlePartOrThrow().data(), blockedPayload);
    receivedRetry.close();
    const duplicate = new zlink.Received();
    assert.equal(dealer.recv(duplicate, zlink.RecvFlags.DontWait), false,
      'the rejected attempt must not have retained or delivered the payload');
    duplicate.close();
    assert.equal(drainCompletions(router).length, 0,
      'ordinary successful SEND must not publish a completion');
  } finally {
    events.close();
    poller.close();
    dealer.close();
    router.close();
    context.close();
  }
});
