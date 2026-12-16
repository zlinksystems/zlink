// SPDX-License-Identifier: MPL-2.0

import type { DealerSocket, Message, RecvFlags, RouterSocket } from '../../src';
import {
  appendMeasurement, connectSockets, emitSocketOptions,
  resolveBatchSize, runBatchPhases, withBatchReceiver, withSockets, type Batch, type SingleOptions
} from './perf_single_common';

const zlink: typeof import('../../src') = require('@zlink-systems/zlink');
const SERVER_RID = zlink.RoutingId.from('RECEIVER');
const CLIENT_RID = zlink.RoutingId.from('SENDER');

// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.
const SINGLE_REQREP_BATCH = new Map([
  [64, 1024],
  [256, 1024],
  [1024, 1024],
  [4096, 466],
  [16384, 7],
  [65536, 1],
]);

export function resolveReqRepBatchSize(msgSize: number): number {
  const defaultBatch = SINGLE_REQREP_BATCH.get(msgSize);
  if (defaultBatch === undefined) throw new Error(`unsupported single REQREP msg size: ${msgSize}`);
  return resolveBatchSize(msgSize, defaultBatch);
}

export function runSocketReqRep(msgSize: number, options: SingleOptions, routedClient: boolean) {
  const size = resolveReqRepBatchSize(msgSize);
  return withSockets(
    ctx => routedClient ? zlink.createRouterSocket(ctx) : zlink.createDealerSocket(ctx),
    zlink.createRouterSocket, async (client, replier) => {
      client.setRoutingId(CLIENT_RID);
      if (routedClient) {
        const router = client as RouterSocket;
        replier.setRoutingId(SERVER_RID);
        router.options.mandatory = true;
      }
      await connectSockets(replier, client, options.transport, 'reqrep',
        routedClient ? [replier, client] : [replier]);
      emitSocketOptions(client, replier, size);
      const poller = zlink.createPoller();
      const events = zlink.createPollEvents(1);
      const request = new zlink.Received();
      const receive = (flags: RecvFlags) => replier.recv(request, flags);
      const beginRequest = routedClient
        ? () => (client as RouterSocket).request(SERVER_RID)
        : () => (client as DealerSocket).request();
      let activeBatch: Batch;
      let remaining = 0;
      let failed = false;
      let failure: unknown;
      function rejectReply(error: unknown) {
        if (!failed) failure = error;
        failed = true;
        remaining -= 1;
      }
      function completeReply(parts: Message[]) {
        try {
          try {
            activeBatch.record(parts);
          } finally {
            zlink.multipartClose(parts);
          }
        } catch (error) {
          rejectReply(error);
          return;
        }
        remaining -= 1;
      }

      try {
        poller.add(client, [zlink.PollEventFlag.PollCompletion], 0);
        return await withBatchReceiver(replier, receive, (receiveFirst, receiveRemainder, receiveTimeout) =>
          runBatchPhases(msgSize, options, size, async (batch, activeDeadline) => {
            activeBatch = batch;
            remaining = batch.size;
            for (let i = 0; i < batch.size; i += 1) {
              const payload = batch.nextPayload();
              const submission = appendMeasurement(beginRequest(), payload).submit();
              if (submission.result !== zlink.SubmitResult.Ok) {
                const result = Object.keys(zlink.SubmitResult)
                  .find(name => zlink.SubmitResult[name] === submission.result);
                throw new Error(`request submission ${i + 1}/${batch.size} returned ${result}`);
              }
              void submission.reply.then(completeReply, rejectReply);
            }

            for (let i = 0; i < batch.size; i += 1) {
              if (i === 0) receiveFirst(activeDeadline);
              else receiveRemainder(i, activeDeadline);
              if (!request.routingId?.equals(CLIENT_RID) || !request.replyToken) {
                throw new Error('invalid ROUTER request source or token');
              }
              const parts = request.parts;
              let reply = request.reply().message(parts[0]);
              for (let part = 1; part < parts.length; part += 1) {
                reply = reply.message(parts[part]);
              }
              // ReplySubmitOperation.submit returns void. A rejection throws
              // SubmitError synchronously, including BACKPRESSURED.
              reply.submit();
            }

            // The public poller drains completions synchronously on this thread.
            // The microtask turn runs the resolved Promises on the same thread.
            let timeout = receiveTimeout(activeDeadline);
            while (remaining > 0) {
              const ready = poller.wait(events, timeout);
              await undefined;
              if (remaining === 0 || timeout === 0) break;
              // Give completions one final nonblocking drain after a timed wait.
              timeout = timeout > 0 && ready === 0 ? 0 : receiveTimeout(activeDeadline);
            }
            if (remaining > 0) throw new Error('receive timed out waiting for reply completion');
            if (failed) throw failure;
          }));
      } finally {
        poller.close();
        events.close();
        request.close();
      }
    });
}
