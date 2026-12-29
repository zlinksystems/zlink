// SPDX-License-Identifier: MPL-2.0

import test from 'node:test';
import assert from 'node:assert/strict';
import { constants } from 'node:os';
import { CompletionPollerDriver, mockCompletionDrain } from './completion_poller';

const zlink = require('@zlink-systems/zlink');
const {
  CompletionOwner, completionOwnerOf,
} = require('../../dist/zlink/runtime/messaging/completion_owner');

const WITHDRAW = Symbol.for('@zlink-systems/zlink:withdraw-request');
const COMPLETION_WRITABLE = 3;
const LARGE = 'x'.repeat(65_536);
// Room for one large record.
const RECORD_HWM = BigInt(LARGE.length + 64);
const TIMEOUT_MS = 10_000;
let sequence = 0;

function withdraw(submission: any): boolean {
  return submission[WITHDRAW]();
}

async function assertCanceled(submission: any): Promise<void> {
  await assert.rejects(submission.admitted, { name: 'AbortError' });
  await assert.rejects(submission.reply, { name: 'AbortError' });
}

/** A DEALER whose ROUTER peer has room for one large record. */
function connectedPair(t: any) {
  const context = zlink.createContext();
  context.options.autoHwmEnabled = false;
  const dealer = zlink.createDealerSocket(context);
  const router = zlink.createRouterSocket(context);
  const received = new zlink.Received();
  dealer.options.linger = 0;
  router.options.linger = 0;
  router.options.recvTimeout = TIMEOUT_MS;
  dealer.options.sendHwm = RECORD_HWM;
  router.options.recvHwm = RECORD_HWM;
  const endpoint = `inproc://node-request-withdraw-${process.pid}-${++sequence}`;
  router.bind(endpoint);
  dealer.connect(endpoint);
  const completions = new CompletionPollerDriver(context, dealer);
  t.after(() => {
    received.close();
    completions.close();
    dealer.close();
    router.close();
    context.close();
  });
  dealer.send().message('ready').submit_sync();
  assert.equal(router.recv(received), true);
  return {
    dealer,
    completions,
    owner: completionOwnerOf(dealer),
    occupy: () => dealer.send().message(LARGE).submit_sync(),
    request: (text: string) =>
      dealer.request().message(LARGE + text).timeout(TIMEOUT_MS).submit(),
    send: (text: string) => dealer.send().message(LARGE + text).submit(),
    /** The next record that arrives, while the DEALER's owner makes progress. */
    receive(): string {
      const deadline = Date.now() + TIMEOUT_MS;
      while (!router.recv(received, zlink.RecvFlags.DontWait)) {
        assert.ok(Date.now() < deadline, 'no record arrived');
        completions.wait(1);
      }
      return received.singlePartOrThrow().getString().replace(LARGE, '');
    },
    reply: (text: string) => received.reply().message(text).submit(),
    async replyText(submission: any): Promise<string> {
      const parts = await completions.settle<any[]>(submission.reply, TIMEOUT_MS);
      try { return parts[0].getString(); }
      finally { parts.forEach((part) => part.close()); }
    },
  };
}

function controlledSendOwner(results: any[]) {
  const owner = new CompletionOwner(null) as any;
  const publicOwner = {};
  owner.transferToPublic(publicOwner);
  const records: any[] = [];
  let attempts = 0;
  const drain = mockCompletionDrain(() => records.shift() ?? null);
  owner.native = {
    socketSubmitSend: () => {
      const result = results[attempts++];
      if (result instanceof Error) throw result;
      return result;
    },
    socketCompletionDrain: (...args: Parameters<typeof drain>) => drain(...args),
  };
  return {
    owner,
    get attempts() { return attempts; },
    send: () => owner.submitSend(Buffer.from('controlled'), null),
    writable: (completionId: bigint, userContext = 1n) => {
      records.push({
        kind: COMPLETION_WRITABLE,
        completionId,
        userContext,
        sendResult: 0,
        terminalErrno: 0,
        requestResult: 0,
      });
      owner.drain(publicOwner);
    },
  };
}

test('withdrawn requests are never sent and the live one behind them is', async (t) => {
  const pair = connectedPair(t);
  pair.occupy();
  const ended = Array.from({ length: 20 }, (_, index) => pair.request(`ended-${index}`));
  const live = pair.request('live');
  for (const request of [...ended, live]) {
    assert.equal(request.result, zlink.SubmitResult.Backpressured);
    assert.deepEqual(Object.keys(request), ['result', 'admitted', 'reply']);
  }
  for (const request of ended) {
    assert.equal(withdraw(request), true);
    assert.equal(withdraw(request), false);
    await assertCanceled(request);
  }
  assert.equal(pair.owner.hasManagedWritableWait(), true, 'the live request still waits');
  assert.equal(pair.owner.byToken.size, 21, 'Core still owns every wait token');

  // Room appears only now, and the withdrawn requests asked for it first.
  assert.equal(pair.receive(), '');
  assert.equal(pair.receive(), 'live');
  assert.equal(pair.owner.hasManagedWritableWait(), false);
  pair.reply('live reply');
  assert.equal(await pair.replyText(live), 'live reply');

  pair.dealer.send().message('last').submit_sync();
  assert.equal(pair.receive(), 'last');
  // Every wait token has been taken from Core by now, or is taken here.
  const deadline = Date.now() + TIMEOUT_MS;
  while (pair.owner.byToken.size > 0 && Date.now() < deadline) pair.completions.wait(10);
  assert.equal(pair.owner.byToken.size, 0);
  assert.equal(pair.owner.byId.size, 0);
});

test('withdrawing a sent request changes nothing and its reply arrives', async (t) => {
  const pair = connectedPair(t);
  const immediate = pair.request('immediate');
  assert.equal(immediate.result, zlink.SubmitResult.Ok);
  assert.equal(immediate[WITHDRAW], undefined, 'a request sent at submit has nothing to withdraw');

  const waited = pair.request('waited');
  assert.equal(waited.result, zlink.SubmitResult.Backpressured);
  assert.equal(pair.receive(), 'immediate');
  pair.reply('first');
  assert.equal(await pair.replyText(immediate), 'first');
  assert.equal(pair.receive(), 'waited');
  assert.equal(withdraw(waited), false);
  await waited.admitted;
  pair.reply('second');
  assert.equal(await pair.replyText(waited), 'second');
  assert.equal(withdraw(waited), false);
});

test('withdrawing around the retry leaves one result that both sides agree on', async (t) => {
  const pair = connectedPair(t);
  const outcomes = new Set<string>();
  for (let round = 0; round < 40; round += 1) {
    const step = round % 4;
    pair.occupy();
    const request = pair.request('raced');
    assert.equal(request.result, zlink.SubmitResult.Backpressured);
    let taken: boolean | undefined;
    if (step === 0) taken = withdraw(request); // Before there is room.
    assert.equal(pair.receive(), '');
    if (step === 1) taken = withdraw(request); // Room, and maybe a retry already.
    if (step >= 2) await pair.completions.settle(request.admitted, TIMEOUT_MS);
    taken ??= withdraw(request); // Sent.
    assert.equal(withdraw(request), false);
    outcomes.add(`${step}:${taken}`);

    if (taken) {
      await assertCanceled(request);
    } else {
      assert.equal(pair.receive(), 'raced');
      pair.reply('raced reply');
      assert.equal(await pair.replyText(request), 'raced reply');
      await request.admitted;
    }
    const marked = pair.dealer.send().message('marker').submit();
    assert.equal(pair.receive(), 'marker', 'nothing else is sent before the marker');
    await marked.admitted;
    assert.equal(pair.owner.hasManagedWritableWait(), false);
  }
  assert.ok(outcomes.has('0:true') && outcomes.has('2:false') && outcomes.has('3:false'));
});

test('a request withdrawn after its WRITABLE record was taken is not sent', async () => {
  const owner = new CompletionOwner(null) as any;
  const publicOwner = {};
  owner.transferToPublic(publicOwner);
  const records: any[] = [];
  let submissions = 0;
  let failure: Error | undefined = new Error('drain failed');
  const drain = mockCompletionDrain(() => records.shift() ?? null);
  owner.native = {
    socketSubmitRequest: (
      _handle: unknown, _target: unknown, _parts: unknown, _timeout: number, _flags: number,
      token: bigint
    ) => {
      submissions += 1;
      records.push({ kind: 3, completionId: 1n, userContext: token, sendResult: 0,
        terminalErrno: 0, requestResult: 0 });
      return { result: zlink.SubmitResult.Backpressured,
        nativeErrno: constants.errno.EAGAIN, completionId: 1n };
    },
    socketCompletionDrain: (...args: Parameters<typeof drain>) => {
      const count = drain(...args);
      if (failure !== undefined) throw failure;
      return count;
    },
  };
  try {
    const request = owner.submitRequest(Buffer.from('retained'), null, 1000);
    assert.throws(() => owner.drain(publicOwner), failure);
    assert.equal(withdraw(request), true);
    await assertCanceled(request);
    assert.equal(owner.hasManagedWritableWait(), false);
    failure = undefined;
    assert.equal(owner.drain(publicOwner), 0);
    assert.equal(submissions, 1);
    assert.equal(owner.byToken.size, 0);
    assert.equal(owner.byId.size, 0);
  } finally { owner.close(); }
});

test('a withdrawn send is skipped and the next send is submitted', async () => {
  const owner = controlledSendOwner([
    {
      result: zlink.SubmitResult.Backpressured,
      nativeErrno: constants.errno.EAGAIN,
      completionId: 1n,
    },
    { result: zlink.SubmitResult.Ok, nativeErrno: 0, completionId: 0n },
  ]);
  try {
    const ended = owner.send();
    assert.equal(withdraw(ended), true);
    await assert.rejects(ended.admitted, { name: 'AbortError' });
    owner.writable(1n);
    assert.equal(owner.attempts, 1, 'the withdrawn send is not resubmitted');

    const live = owner.send();
    assert.equal(live.result, zlink.SubmitResult.Ok);
    await live.admitted;
    assert.equal(owner.attempts, 2);
  } finally {
    owner.owner.close();
  }
});

test('a withdrawn send is not received when room returns and the next send is', async (t) => {
  const pair = connectedPair(t);
  pair.occupy();
  const ended = pair.send('ended');
  const live = pair.send('live');
  assert.equal(ended.result, zlink.SubmitResult.Backpressured);
  assert.equal(live.result, zlink.SubmitResult.Backpressured);
  assert.equal(withdraw(ended), true);
  await assert.rejects(ended.admitted, { name: 'AbortError' });

  assert.equal(pair.receive(), '');
  assert.equal(pair.receive(), 'live');
  await live.admitted;
  assert.equal(pair.owner.hasManagedWritableWait(), false);
});

test('an accepted send retry succeeds and cannot be withdrawn', async () => {
  const owner = controlledSendOwner([
    { result: zlink.SubmitResult.Backpressured, nativeErrno: constants.errno.EAGAIN, completionId: 1n },
    { result: zlink.SubmitResult.Ok, nativeErrno: 0, completionId: 0n },
  ]);
  try {
    const send = owner.send();
    owner.writable(1n);
    await send.admitted;
    assert.equal(withdraw(send), false);
    assert.equal(owner.attempts, 2);
  } finally {
    owner.owner.close();
  }
});

test('a send that is backpressured again can be withdrawn before its next retry', async () => {
  const owner = controlledSendOwner([
    {
      result: zlink.SubmitResult.Backpressured,
      nativeErrno: constants.errno.EAGAIN,
      completionId: 1n,
    },
    {
      result: zlink.SubmitResult.Backpressured,
      nativeErrno: constants.errno.EAGAIN,
      completionId: 2n,
    },
    { result: zlink.SubmitResult.Ok, nativeErrno: 0, completionId: 0n },
  ]);
  try {
    const ended = owner.send();
    owner.writable(1n);
    assert.equal(owner.attempts, 2);
    assert.equal(withdraw(ended), true);
    await assert.rejects(ended.admitted, { name: 'AbortError' });
    owner.writable(2n);
    assert.equal(owner.attempts, 2, 'the second WRITABLE cannot retry the withdrawn send');

    const live = owner.send();
    assert.equal(live.result, zlink.SubmitResult.Ok);
    await live.admitted;
    assert.equal(owner.attempts, 3);
  } finally {
    owner.owner.close();
  }
});

test('a retry submit error ends the send with that error', async () => {
  const owner = controlledSendOwner([
    {
      result: zlink.SubmitResult.Backpressured,
      nativeErrno: constants.errno.EAGAIN,
      completionId: 1n,
    },
    new Error('retry submit failed'),
  ]);
  try {
    const send = owner.send();
    owner.writable(1n);
    await assert.rejects(send.admitted);
    assert.equal(withdraw(send), false);
    assert.equal(owner.attempts, 2);
  } finally {
    owner.owner.close();
  }
});
