// SPDX-License-Identifier: MPL-2.0

import type { DealerSocket, RecvFlags, RouterSocket } from '../../src';
import {
  appendMeasurement, connectSockets, emitSocketOptions, receiveBatchMessage,
  resolveBatchSize, runBatchPhases, withSockets, type SingleOptions
} from './perf_single_common';

const zlink: typeof import('../../src') = require('@zlink-systems/zlink');
const SERVER_RID = zlink.RoutingId.from('SERVER');
const CLIENT_RID = zlink.RoutingId.from('CLIENT');

// PERF_SINGLE_TEST_POLICY §1.1.3, request-reply batch sizes.
const REQREP_BATCH_SIZES = new Map([
  [64, 1024],
  [256, 1024],
  [1024, 1024],
  [4096, 466],
  [16384, 7],
  [65536, 1],
]);

export function resolveReqRepBatchSize(msgSize: number, explicit?: number): number {
  const defaultBatch = REQREP_BATCH_SIZES.get(msgSize);
  if (defaultBatch === undefined) throw new Error(`unsupported single REQREP msg size: ${msgSize}`);
  return resolveBatchSize(msgSize, explicit, defaultBatch);
}

export function runSocketReqRep(msgSize: number, options: SingleOptions, routedClient: boolean) {
  const size = resolveReqRepBatchSize(msgSize, options.batch);
  return withSockets(
    ctx => routedClient ? zlink.createRouterSocket(ctx) : zlink.createDealerSocket(ctx),
    zlink.createRouterSocket, async (client, replier) => {
      client.setRoutingId(CLIENT_RID);
      replier.setRoutingId(SERVER_RID);
      replier.options.mandatory = true;
      if (routedClient) {
        const router = client as RouterSocket;
        router.options.setConnectRoutingId(SERVER_RID);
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
      const requestTimeout = client.options.recvTimeout;
      try {
        poller.add(client, [zlink.PollEventFlag.PollCompletion], 0);
        return await runBatchPhases(msgSize, options, size, async (batch) => {
          let remaining = batch.size;
          let failure: unknown;
          for (let i = 0; i < batch.size; i += 1) {
            const payload = batch.nextPayload();
            const submission = appendMeasurement(beginRequest(), payload).timeout(requestTimeout).submit();
            if (submission.result !== zlink.SubmitResult.Ok) {
              const result = Object.keys(zlink.SubmitResult)
                .find(name => zlink.SubmitResult[name] === submission.result);
              throw new Error(`request submission ${i + 1}/${batch.size} returned ${result}`);
            }
            void submission.reply.then(parts => {
              try {
                try {
                  batch.record(parts);
                } finally {
                  zlink.multipartClose(parts);
                }
              } catch (error) {
                failure ??= error;
              } finally {
                remaining -= 1;
              }
            }, error => {
              failure ??= error;
              remaining -= 1;
            });
          }

          for (let i = 0; i < batch.size; i += 1) {
            receiveBatchMessage(receive, i);
            const parts = request.parts;
            let reply = request.reply().message(parts[0]);
            for (let part = 1; part < parts.length; part += 1) {
              reply = reply.message(parts[part]);
            }
            reply.submit();
          }

          // The public poller drains completions synchronously on this thread.
          // The microtask turn runs the resolved Promises on the same thread.
          while (remaining > 0) {
            poller.wait(events, -1);
            await Promise.resolve();
            if (failure !== undefined) throw failure;
          }
        });
      } finally {
        poller.close();
        events.close();
        request.close();
      }
    });
}
