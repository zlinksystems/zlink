// SPDX-License-Identifier: MPL-2.0

'use strict';

import type {
  BaseSocket, Context, Message, Received, RoutingId, RecvFlags as ReceiveFlags, TopicMessage
} from '../../src';

const zlink: typeof import('../../src') = require('@zlink-systems/zlink');
const { MonitorEventType, PollEventFlag, RecvFlags, RecvResult } = zlink;
const {
  createMetricCollector, createPayload, createRunId,
  integerEnv, MIN_MSG_SIZE, parseSingleBatch, SINGLE_WARMUP_MS, singleDurationSeconds, singleSocketTimeoutMs,
  summarizeMetrics, stampPayload
} = require('../common/perf_metrics');
const currentEpochNs: () => bigint = require('../common/perf_metrics').currentEpochNs;
const { benchmarkEndpoint } = require('../common/perf_endpoint');
const { configureTlsClient, configureTlsServer } = require('../common/perf_tls');

const EMPTY_PART = Buffer.alloc(0);
const PART_COUNT = process.env.PERF_PART_COUNT === '1' ? 1 : 2;
const NS_PER_MS = 1_000_000n;
// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.
const SINGLE_BATCH_BYTE_BUDGET = 4 * 1024 * 1024;
// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.
const SINGLE_BATCH_MAX = 1024;

type MeasurementSocket = Exclude<BaseSocket, ReturnType<typeof zlink.createStreamSocket>>;

export interface SingleOptions {
  transport: string;
  duration: number;
}

export interface Batch {
  size: number;
  nextPayload(): Buffer;
  record(parts: readonly Message[]): void;
}

function resolveBatchSize(msgSize: number, defaultBatch?: number): number {
  return parseSingleBatch(process.env.PERF_SINGLE_BATCH)
    ?? defaultBatch
    ?? Math.min(SINGLE_BATCH_MAX, Math.max(1, Math.floor(SINGLE_BATCH_BYTE_BUDGET / msgSize)));
}

function appendMeasurement<T extends { message(payload: Buffer): T }>(
  operation: { message(payload: Buffer): T }, payload: Buffer
): T {
  const submit = operation.message(payload);
  return PART_COUNT === 2 ? submit.message(EMPTY_PART) : submit;
}

function applyContextPolicy(ctx: Context): void {
  ctx.options.ioThreads = integerEnv('PERF_IO_THREADS', 1);
  const maxSockets = integerEnv('PERF_MAX_SOCKETS', 0);
  if (maxSockets > 0) ctx.options.maxSockets = maxSockets;
  ctx.options.autoHwmEnabled = false;
}

function applySocketPolicy(socket: MeasurementSocket): void {
  const manual = process.env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES === '1';
  const hwm = manual ? integerEnv('PERF_SINGLE_HWM', 0) : 0;
  if (manual && (integerEnv('PERF_SINGLE_SNDBUF', -1) >= 0
                 || integerEnv('PERF_SINGLE_RCVBUF', -1) >= 0)) {
    throw new Error('the Node public socket API does not expose SNDBUF/RCVBUF');
  }
  socket.options.sendHwm = BigInt(manual ? integerEnv('PERF_SINGLE_SNDHWM', hwm) : 0);
  socket.options.recvHwm = BigInt(manual ? integerEnv('PERF_SINGLE_RCVHWM', hwm) : 0);
  socket.options.sendTimeout = singleSocketTimeoutMs('PERF_SINGLE_SNDTIMEO_MS');
  socket.options.recvTimeout = -1;
  socket.options.submitRetryMode = zlink.SubmitRetryMode.Off;
  socket.options.linger = 0;
}

async function withSockets<S extends MeasurementSocket, R extends MeasurementSocket, T>(
  createSender: (ctx: Context) => S,
  createReceiver: (ctx: Context) => R,
  run: (sender: S, receiver: R) => Promise<T>
): Promise<T> {
  const ctx = zlink.createContext();
  let sender: S | undefined;
  let receiver: R | undefined;
  try {
    applyContextPolicy(ctx);
    sender = createSender(ctx);
    receiver = createReceiver(ctx);
    applySocketPolicy(sender);
    applySocketPolicy(receiver);
    return await run(sender, receiver);
  } finally {
    try {
      receiver?.close();
    } finally {
      try {
        sender?.close();
      } finally {
        ctx.close();
      }
    }
  }
}

async function connectSockets(
  binder: MeasurementSocket,
  connector: MeasurementSocket,
  transport: string,
  token: string,
  routingSockets: readonly MeasurementSocket[] = []
): Promise<void> {
  configureTlsServer(binder, transport);
  configureTlsClient(connector, transport);
  const endpoint = transport === 'ipc' || transport === 'inproc'
    ? await benchmarkEndpoint(transport, token)
    : `${transport}://127.0.0.1:*`;
  binder.bind(endpoint);
  const monitors: ReturnType<MeasurementSocket['monitorOpen']>[] = [];
  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(2);
  try {
    const endpoints = [binder, connector];
    for (const socket of endpoints) {
      monitors.push(socket.monitorOpen([MonitorEventType.ConnectionReady]));
    }
    connector.connect(binder.options.lastEndpoint);
    const timeoutMs = integerEnv('PERF_CONNECT_READY_TIMEOUT_MS', 1000);
    for (const [slot, monitor] of monitors.entries()) {
      const socket = endpoints[slot];
      const activity = routingSockets.includes(socket);
      poller.add(monitor, [PollEventFlag.PollIn], 0);
      if (activity) poller.add(socket, [PollEventFlag.PollIn], 1);
      const deadline = currentEpochNs() + BigInt(timeoutMs) * NS_PER_MS;
      let ready = false;
      while (!ready) {
        const remaining = deadline - currentEpochNs();
        if (remaining <= 0n) throw new Error(`connection ready timeout after ${timeoutMs}ms`);
        const count = poller.wait(events, Math.max(1, Number(remaining / NS_PER_MS)));
        for (let i = 0; i < count; i += 1) {
          if (events.slot(i) === 0) {
            ready = monitor.recv(RecvFlags.DontWait)?.event === MonitorEventType.ConnectionReady;
          }
        }
      }
      poller.remove(monitor);
      if (activity) poller.remove(socket);
    }
  } finally {
    poller.close();
    events.close();
    for (const monitor of monitors) monitor.close();
  }
}

function emitSocketOptions(sender: MeasurementSocket, receiver: MeasurementSocket, batch: number) {
  const { sendHwm: sendSndHwm, recvHwm: sendRcvHwm } = sender.options;
  const { sendHwm: recvSndHwm, recvHwm: recvRcvHwm } = receiver.options;
  console.error(`SOCKET_OPTIONS,sender,${sendSndHwm},${sendRcvHwm},${batch}`);
  console.error(`SOCKET_OPTIONS,receiver,${recvSndHwm},${recvRcvHwm},${batch}`);
  if (process.env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES !== '1'
      && [sendSndHwm, sendRcvHwm, recvSndHwm, recvRcvHwm].some(hwm => hwm !== 0n)) {
    throw new Error('single benchmark requires SNDHWM=0 and RCVHWM=0 on both sockets');
  }
}

async function withBatchReceiver<T>(
  receiver: MeasurementSocket,
  receive: (flags: ReceiveFlags) => boolean,
  run: (
    receiveFirst: (activeDeadline?: bigint) => void,
    receiveRemainder: (index: number, activeDeadline?: bigint) => void,
    receiveTimeout: (activeDeadline?: bigint) => number
  ) => Promise<T>,
  pubsub = false
): Promise<T> {
  const recvTimeout = singleSocketTimeoutMs('PERF_SINGLE_RCVTIMEO_MS');
  const finishTimeout = pubsub
    ? singleSocketTimeoutMs('PERF_SINGLE_PUBSUB_RCVTIMEO_MS', recvTimeout) : recvTimeout;
  const finishBudgetNs = BigInt(finishTimeout) * NS_PER_MS;
  function receiveTimeout(activeDeadline?: bigint): number {
    if (activeDeadline === undefined) return -1;
    const remaining = activeDeadline + finishBudgetNs - currentEpochNs();
    return remaining <= 0n ? 0 : Number(remaining / NS_PER_MS);
  }

  function receiveBlocking(index: number, timeout: number): void {
    if (timeout !== 0) {
      if (timeout > 0) receiver.options.recvTimeout = timeout;
      try {
        if (receive(RecvFlags.None)) return;
      } catch (error) {
        if (!(error instanceof zlink.RecvError && error.result === RecvResult.NoData)) throw error;
      } finally {
        if (timeout > 0) receiver.options.recvTimeout = -1;
      }
    }
    throw new Error(`receive timed out at batch message ${index + 1}`);
  }

  function drainThenReceive(index: number, activeDeadline?: bigint): void {
    if (receive(RecvFlags.DontWait)) return;
    receiveBlocking(index, receiveTimeout(activeDeadline));
  }

  const poller = zlink.createPoller();
  const events = zlink.createPollEvents(2);
  const timer = zlink.createTimer();
  let armed = false;

  function receiveBatchFirst(activeDeadline?: bigint): void {
    do {
      if (activeDeadline !== undefined) {
        const remaining = activeDeadline - currentEpochNs();
        if (remaining <= 0n) {
          drainThenReceive(0, activeDeadline);
          return;
        }
        // One active deadline wakes the first receive even when the peer is silent.
        if (!armed) {
          timer.start(remaining, 1n);
          armed = true;
        }
      }
      poller.wait(events, -1);
    } while (!receive(RecvFlags.DontWait));
  }

  try {
    poller.add(receiver, [PollEventFlag.PollIn], 0);
    poller.add(timer, 1);
    return await run(receiveBatchFirst, drainThenReceive, receiveTimeout);
  } finally {
    poller.close();
    timer.close();
    events.close();
  }
}

async function runBatchPhases(
  msgSize: number,
  options: SingleOptions,
  size: number,
  runBatch: (batch: Batch, activeDeadline?: bigint) => void | Promise<void>
) {
  const runId = createRunId();
  const payload = createPayload(msgSize);
  let phase = 0;
  let seq = 0n;
  let collector: ReturnType<typeof createMetricCollector> | undefined;
  const batch: Batch = {
    size,
    nextPayload() {
      stampPayload(payload, { runId, msgSize, phase, seq: ++seq });
      return payload;
    },
    record(parts) {
      if (collector === undefined) return;
      const receivedAtNs = currentEpochNs();
      if (parts.length !== PART_COUNT || (PART_COUNT === 2 && parts[1].size() !== 0)) return;
      collector.recordPayload(parts[0].data(), receivedAtNs);
    }
  };

  async function runUntil(deadline: bigint, active = false) {
    const activeDeadline = active ? deadline : undefined;
    while (currentEpochNs() < deadline) {
      const completion = runBatch(batch, activeDeadline);
      if (completion !== undefined) await completion;
    }
  }
  await runUntil(currentEpochNs() + BigInt(SINGLE_WARMUP_MS) * NS_PER_MS);
  phase = 1;
  const activeStartNs = currentEpochNs();
  const activeStopNs = activeStartNs + BigInt(Math.round(options.duration * 1_000_000_000));
  collector = createMetricCollector({ runId, msgSize, activeStartNs, activeStopNs });
  await runUntil(activeStopNs, true);
  return collector.finish();
}

function runOneWay(
  msgSize: number,
  options: SingleOptions,
  sender: MeasurementSocket,
  receiver: MeasurementSocket,
  envelope: Received | TopicMessage,
  send: (payload: Buffer) => void,
  receive: (flags: ReceiveFlags) => boolean,
  pubsub = false,
  expectedSender?: RoutingId
) {
  const size = resolveBatchSize(msgSize);
  emitSocketOptions(sender, receiver, size);
  const receiveChecked = (flags: ReceiveFlags) => {
    if (!receive(flags)) return false;
    if (expectedSender) {
      if (!envelope.routingId?.equals(expectedSender) || ('replyToken' in envelope && envelope.replyToken)) {
        throw new Error('invalid one-way ROUTER source or reply token');
      }
    } else if (envelope.routingId) {
      throw new Error('unexpected raw receive routing identity');
    }
    return true;
  };
  return withBatchReceiver(receiver, receiveChecked, (receiveFirst, receiveRemainder) =>
    runBatchPhases(msgSize, options, size, (batch, activeDeadline) => {
      for (let i = 0; i < batch.size; i += 1) send(batch.nextPayload());
      receiveFirst(activeDeadline);
      batch.record(envelope.parts);
      for (let i = 1; i < batch.size; i += 1) {
        receiveRemainder(i, activeDeadline);
        batch.record(envelope.parts);
      }
    }), pubsub);
}

function parseSingleBinaryArgs(argv: string[]) {
  if (argv.length !== 3) throw new Error('usage: <binary> <lib_name> <transport> <size>');
  const [libName, rawTransport, rawSize] = argv;
  const msgSize = Number(rawSize);
  if (!Number.isSafeInteger(msgSize) || msgSize < MIN_MSG_SIZE || msgSize > 0xffff_ffff) {
    throw new Error(`invalid single msg size: ${rawSize}`);
  }
  const transport = rawTransport.toLowerCase();
  const duration = singleDurationSeconds(Number(process.env.PERF_SINGLE_DURATION_SECONDS ?? 5));
  return { libName, transport, msgSize, duration };
}

async function runCase(
  pattern: string,
  benchmark: (msgSize: number, options: SingleOptions) => Promise<any>
): Promise<void> {
  try {
    const options = parseSingleBinaryArgs(process.argv.slice(2));
    const result = await benchmark(options.msgSize, options);
    for (const line of summarizeMetrics(
      pattern, options.transport, options.msgSize, result.latenciesNs,
      options.duration, options.libName, result.accepted, result.latencyMeanNs
    )) console.log(line);
  } catch (error) {
    console.error(error);
    process.exitCode = 1;
  }
}

export {
  appendMeasurement, applyContextPolicy, connectSockets, emitSocketOptions,
  resolveBatchSize,
  runBatchPhases, runCase, runOneWay, withBatchReceiver, withSockets
};
