// SPDX-License-Identifier: MPL-2.0

'use strict';

import type { ChildProcessWithoutNullStreams } from 'node:child_process';

const { once } = require('node:events');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const {
  benchmarkEndpoint,
  resolveMultiMonitorHwm,
  resolveMultiStreamClientCount
} = require('./perf_multi_common');
const { monotonicMs } = require('../common/perf_metrics');
const {
  MULTI_DRAIN_LIMIT_SECONDS, PHASE_ACTIVE, PHASE_LATENCY, SETTLE_NS, pacedLatencySeconds
} = require('./perf_multi_measurement');
const { resolveMultiConnectReadyTimeoutMs } = require('../common/perf_args');

type ManagedProcess = ChildProcessWithoutNullStreams;
type LineWaiter = (line: string) => boolean;

interface ProcessCaptureState {
  seenLines: string[];
  stderrLines: string[];
  waiters: LineWaiter[];
}

const processCaptureStates = new WeakMap<ManagedProcess, ProcessCaptureState>();

function processCaptureState(processRef: ManagedProcess): ProcessCaptureState {
  const state = processCaptureStates.get(processRef);
  if (!state) {
    throw new Error('process output is not managed by perf_multi_orchestrator');
  }
  return state;
}

function collectLines(stream, onLine) {
  let buffered = '';
  stream.setEncoding('utf8');
  stream.on('data', (chunk) => {
    buffered += chunk;
    while (true) {
      const newline = buffered.indexOf('\n');
      if (newline === -1) {
        break;
      }
      const line = buffered.slice(0, newline).trim();
      buffered = buffered.slice(newline + 1);
      if (line) {
        onLine(line);
      }
    }
  });
}

async function waitForLine(processRef, expected, label, timeoutMs) {
  return new Promise<void>((resolve, reject) => {
    let done = false;
    const state = processCaptureState(processRef);
    if (state.seenLines.includes(expected)) {
      resolve();
      return;
    }
    const timeout = setTimeout(() => {
      if (!done) {
        done = true;
        reject(new Error(`${label} timeout waiting for ${expected}`));
      }
    }, timeoutMs);
    processRef.once('exit', (code) => {
      if (!done) {
        done = true;
        clearTimeout(timeout);
        reject(new Error(`${label} exited before ${expected}: ${code}`));
      }
    });
    state.waiters.push((line) => {
      if (!done && line === expected) {
        done = true;
        clearTimeout(timeout);
        resolve();
        return true;
      }
      return false;
    });
  });
}

async function waitForExactControlLine(
  processRef,
  expected,
  prefix,
  label,
  timeoutMs
) {
  return new Promise<void>((resolve, reject) => {
    let done = false;
    const state = processCaptureState(processRef);
    const seen = state.seenLines.find((line) => line.startsWith(prefix));
    if (seen !== undefined) {
      if (seen === expected) {
        resolve();
      } else {
        reject(new Error(`${label} token mismatch: got ${seen}, expected ${expected}`));
      }
      return;
    }
    const timeout = setTimeout(() => {
      if (!done) {
        done = true;
        reject(new Error(`${label} timeout waiting for ${expected}`));
      }
    }, timeoutMs);
    processRef.once('exit', (code) => {
      if (!done) {
        done = true;
        clearTimeout(timeout);
        reject(new Error(`${label} exited before ${expected}: ${code}`));
      }
    });
    state.waiters.push((line) => {
      if (done || !line.startsWith(prefix)) {
        return false;
      }
      done = true;
      clearTimeout(timeout);
      if (line === expected) {
        resolve();
      } else {
        reject(new Error(`${label} token mismatch: got ${line}, expected ${expected}`));
      }
      return true;
    });
  });
}

function isControlLine(line) {
  return line.startsWith('READY,')
    || line.startsWith('CLIENT_READY,')
    || line.startsWith('SERVER_START_READY,')
    || line.startsWith('CLIENT_DONE,')
    || line.startsWith('PHASE_');
}

const PHASE_SOURCE = {
  PHASE_DRAINED: { PUBSUB: 'client', DEALER_DEALER: 'server' },
  PHASE_COMPLETE: { PUBSUB: 'client', DEALER_DEALER: 'server' },
  PHASE_DONE: { PUBSUB: 'server' },
  PHASE_CATCHUP: { PUBSUB: 'client' }
};

function forwardMultiPhase(line, source, args, server, client) {
  const match = /^(PHASE_DRAINED|PHASE_COMPLETE|PHASE_DONE|PHASE_CATCHUP),([0-9]+)(?:,([0-9]+))?$/.exec(line);
  if (!match || Number(match[2]) !== args.msgSize) return false;
  const [, token, , count] = match;
  if (PHASE_SOURCE[token][args.pattern] !== source) return false;
  if ((token === 'PHASE_DRAINED' || token === 'PHASE_COMPLETE') && count === undefined) return false;
  if (token === 'PHASE_DRAINED' && Number(count) === 0) return false;
  if (token === 'PHASE_CATCHUP' && count !== undefined) return false;
  if (token === 'PHASE_DONE' && count !== String(PHASE_ACTIVE) && count !== String(PHASE_LATENCY)) {
    return false;
  }
  const target = source === 'server' ? client : server;
  if (!target?.stdin || target.stdin.destroyed) return false;
  const forwarded = token === 'PHASE_DRAINED' ? 'PHASE_PACED' : token;
  target.stdin.write(`${forwarded},${args.msgSize}${count ? `,${count}` : ''}
`);
  return true;
}

function attachProcessCapture(child, resultLines, resultPrefix = 'RESULT,', onLine = null) {
  processCaptureStates.set(child, { seenLines: [], stderrLines: [], waiters: [] });
  collectLines(child.stdout, (line) => {
    const state = processCaptureState(child);
    state.seenLines.push(line);
    onLine?.(line);
    for (const waiter of state.waiters) {
      if (waiter(line)) {
        return;
      }
    }
    if (
      line.startsWith(resultPrefix)
      || line.startsWith('UNSUPPORTED,')
      || line.startsWith('SKIP,')
      || line.startsWith('AUTO_HWM_DETAIL,')
    ) {
      resultLines.push(line);
      return;
    }
    if (!isControlLine(line)) {
      console.log(line);
    }
  });
  collectLines(child.stderr, (line) => {
    processCaptureState(child).stderrLines.push(line);
    console.error(line);
  });
}

function hasProtocolUnsupported(processRef) {
  return processCaptureState(processRef).stderrLines
    .some((line) => line.toLowerCase().includes('protocol not supported'));
}

function hasAddressInUse(processRef) {
  return processCaptureState(processRef).stderrLines
    .some((line) => /address already in use/i.test(line));
}

function stderrText(processRef) {
  return processCaptureState(processRef).stderrLines.join('\n');
}

function startupBindRetryCount(args) {
  const value = Number(args.__startupBindRetry || 0);
  return Number.isFinite(value) && value > 0 ? Math.trunc(value) : 0;
}

function positiveIntegerEnv(...names) {
  for (const name of names) {
    const value = Number(process.env[name] || NaN);
    if (Number.isFinite(value) && value > 0) {
      return Math.trunc(value);
    }
  }
  return null;
}

function processRssKb(pid) {
  try {
    const status = fs.readFileSync(`/proc/${pid}/status`, 'utf8');
    const match = status.match(/^VmRSS:\s+(\d+)\s+kB$/m);
    return match ? Number(match[1]) : 0;
  } catch {
    return 0;
  }
}

function processGroupId(pid) {
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
    const end = stat.lastIndexOf(') ');
    if (end === -1) {
      return null;
    }
    const fields = stat.slice(end + 2).trim().split(/\s+/);
    const groupId = Number(fields[2]);
    return Number.isFinite(groupId) ? groupId : null;
  } catch {
    return null;
  }
}

function processGroupRssKb(rootPid) {
  if (process.platform !== 'linux') {
    return processRssKb(rootPid);
  }
  let total = 0;
  try {
    for (const entry of fs.readdirSync('/proc')) {
      if (!/^\d+$/.test(entry)) {
        continue;
      }
      const pid = Number(entry);
      if (processGroupId(pid) === rootPid) {
        total += processRssKb(pid);
      }
    }
  } catch {
    return processRssKb(rootPid);
  }
  return total || processRssKb(rootPid);
}

function startRssGuard(processRefs, label) {
  const limitKb = positiveIntegerEnv('PERF_MULTI_RSS_LIMIT_KB', 'PERF_RSS_LIMIT_KB');
  if (!limitKb) {
    return {
      promise: new Promise(() => {}),
      stop() {}
    };
  }

  const pollMs = positiveIntegerEnv('PERF_MULTI_RSS_POLL_MS', 'PERF_RSS_POLL_MS') || 250;
  let timer = null;
  let stopped = false;
  const promise = new Promise((_, reject) => {
    timer = setInterval(() => {
      if (stopped) {
        return;
      }
      const samples = [];
      let cellRssKb = 0;
      for (const [name, processRef] of processRefs) {
        if (!processRef || !processRef.pid) {
          continue;
        }
        if (processRef.exitCode !== null || processRef.signalCode !== null) {
          continue;
        }
        const rssKb = processGroupRssKb(processRef.pid);
        samples.push(`${name}=${rssKb}KB`);
        cellRssKb += rssKb;
      }
      if (cellRssKb > limitKb) {
        stopped = true;
        clearInterval(timer);
        reject(new Error(
          `rss guard exceeded for ${label}: cell=${cellRssKb}KB,limit=${limitKb}KB,${samples.join(',')}`
        ));
      }
    }, pollMs);
    if (timer.unref) {
      timer.unref();
    }
  });

  return {
    promise,
    stop() {
      stopped = true;
      if (timer) {
        clearInterval(timer);
      }
    }
  };
}

async function waitForExit(processRef) {
  if (processRef.exitCode !== null || processRef.signalCode !== null) {
    return processRef.exitCode;
  }
  const [code] = await once(processRef, 'exit');
  return code;
}

async function flushProcessOutput() {
  await new Promise((resolve) => setTimeout(resolve, 50));
}

function isClosedPipeError(error) {
  return error
    && (error.code === 'EPIPE'
      || error.code === 'ERR_STREAM_DESTROYED'
      || error.code === 'ERR_STREAM_WRITE_AFTER_END');
}

function ensureChildStdinErrorHandler(processRef) {
  const stdin = processRef?.stdin;
  if (!stdin || processRef.__stdinErrorHandlerAttached) {
    return;
  }
  stdin.on('error', (error) => {
    if (!isClosedPipeError(error)) {
      processRef.__stdinWriteError = error;
    }
  });
  processRef.__stdinErrorHandlerAttached = true;
}

function writeChildLine(processRef, line, options: { end?: boolean } = {}) {
  const stdin = processRef?.stdin;
  if (!stdin || !stdin.writable || stdin.destroyed) {
    return;
  }
  ensureChildStdinErrorHandler(processRef);
  try {
    stdin.write(line, (error) => {
      if (error && !isClosedPipeError(error)) {
        processRef.__stdinWriteError = error;
      }
    });
    if (options.end) {
      stdin.end();
    }
  } catch (error) {
    if (!isClosedPipeError(error)) {
      throw error;
    }
  }
}

async function terminateProcessTree(processRef, timeoutMs = 5000) {
  if (processRef.exitCode !== null || processRef.signalCode !== null) {
    return;
  }
  try {
    process.platform === 'win32' ? processRef.kill('SIGTERM') : process.kill(-processRef.pid, 'SIGTERM');
  } catch (error) {
    if (!error || error.code !== 'ESRCH') {
      throw error;
    }
    return;
  }

  const graceful = await Promise.race([
    waitForExit(processRef).then(() => true),
    new Promise((resolve) => setTimeout(() => resolve(false), timeoutMs))
  ]);
  if (graceful) {
    return;
  }

  try {
    process.platform === 'win32' ? processRef.kill('SIGKILL') : process.kill(-processRef.pid, 'SIGKILL');
  } catch (error) {
    if (!error || error.code !== 'ESRCH') {
      throw error;
    }
    return;
  }
  await waitForExit(processRef);
}

async function stopServer(server, label, timeoutMs = 5000) {
  if (server.exitCode !== null || server.signalCode !== null) {
    if (server.exitCode !== 0) {
      const error = new Error(`${label} failed: ${server.exitCode ?? server.signalCode}`);
      const stderr = stderrText(server);
      if (stderr) {
        error.message = `${error.message}\n${stderr}`;
      }
      throw error;
    }
    return;
  }
  writeChildLine(server, 'STOP\n', { end: true });
  try {
    const graceful = await Promise.race([
      once(server, 'exit'),
      new Promise((resolve) => setTimeout(() => resolve(null), timeoutMs))
    ]);
    if (graceful !== null) {
      const [code] = graceful;
      if (code !== 0) {
        throw new Error(`${label} failed: ${code}`);
      }
      return;
    }

    try {
      process.platform === 'win32' ? server.kill('SIGTERM') : process.kill(-server.pid, 'SIGTERM');
    } catch (error) {
      if (!error || error.code !== 'ESRCH') {
        throw error;
      }
    }
    const terminated = await Promise.race([
      waitForExit(server).then(() => true),
      new Promise((resolve) => setTimeout(() => resolve(false), timeoutMs))
    ]);
    if (terminated) {
      return;
    }
    try {
      process.platform === 'win32' ? server.kill('SIGKILL') : process.kill(-server.pid, 'SIGKILL');
    } catch (error) {
      if (!error || error.code !== 'ESRCH') {
        throw error;
      }
    }
    await waitForExit(server);
  } catch (error) {
    const stderr = stderrText(server);
    if (stderr) {
      error.message = `${error.message}\n${stderr}`;
    }
    throw error;
  }
}

function clientReadyLine(msgSize) {
  return `CLIENT_READY,${msgSize}`;
}

function startLine(msgSize) {
  return `START,${msgSize}`;
}

function serverStartReadyLine(msgSize) {
  return `SERVER_START_READY,${msgSize}`;
}

// PERF_POLICY.md:469-471: only the patterns where the C reference uses a
// runner barrier may use CLIENT_READY/START. The C request/reply and
// send/send echo clients emit no CLIENT_READY
// (bindings/c/perf/multi/src/perf_multi_dealer_dealer_client.cpp,
//  perf_multi_pubsub_client.cpp and the shared stream client are the only
//  C multi clients that do).
function needsClientReady(pattern) {
  return pattern === 'DEALER_DEALER'
    || pattern === 'PUBSUB'
    || pattern === 'STREAM';
}

function needsRunnerStart(pattern) {
  return pattern === 'DEALER_DEALER'
    || pattern === 'PUBSUB'
    || pattern === 'STREAM';
}

function isSocketReqRepPattern(pattern) {
  return pattern === 'DEALER_ROUTER_REQREP'
    || pattern === 'ROUTER_ROUTER_REQREP';
}

function childEnv(args, component) {
  const env = { ...process.env };
  if (args.extraEnv && typeof args.extraEnv === 'object') {
    Object.assign(env, args.extraEnv);
  }
  if (args.transport === 'wss' && env.NODE_TLS_REJECT_UNAUTHORIZED === undefined) {
    env.NODE_TLS_REJECT_UNAUTHORIZED = '0';
    env.NODE_NO_WARNINGS = env.NODE_NO_WARNINGS || '1';
  }
  env.PERF_MULTI_PATTERN = String(args.pattern || env.PERF_MULTI_PATTERN || '');
  env.PERF_MULTI_TRANSPORT = String(args.transport || env.PERF_MULTI_TRANSPORT || '');
  // C parity (bindings/c/perf/run_comparison.py ~L1830): each spawned
  // perf process is tagged with its component (server|client) so the
  // AUTO_HWM_DETAIL lines carry per-component identity and the
  // `## Auto-HWM Detail` table emits per-component (client/server) rows
  // instead of a single `process` row.
  if (component) {
    env.PERF_MULTI_COMPONENT = String(component);
  }
  if (Number.isFinite(args.hwm)) {
    env.PERF_MULTI_HWM = String(args.hwm);
  }
  if (Number.isFinite(args.sendHwm)) {
    env.PERF_MULTI_SNDHWM = String(args.sendHwm);
  }
  if (Number.isFinite(args.recvHwm)) {
    env.PERF_MULTI_RCVHWM = String(args.recvHwm);
  }
  if (args.sndbuf) {
    env.PERF_MULTI_SNDBUF = String(args.sndbuf);
  }
  if (args.rcvbuf) {
    env.PERF_MULTI_RCVBUF = String(args.rcvbuf);
  }
  if (args.autoHwmProfile) {
    env.PERF_CTX_AUTO_HWM_PROFILE = String(args.autoHwmProfile);
  }
  if (Number.isFinite(args.sendTimeoutMs)) {
    env.PERF_MULTI_SNDTIMEO_MS = String(args.sendTimeoutMs);
  }
  if (Number.isFinite(args.recvTimeoutMs)) {
    env.PERF_MULTI_RCVTIMEO_MS = String(args.recvTimeoutMs);
  }
  env.PERF_MULTI_CONNECT_READY_TIMEOUT_MS =
    String(resolveMultiConnectReadyTimeoutMs(args.connectReadyTimeoutMs));
  env.PERF_MULTI_MONITOR_HWM_BYTES = String(resolveMultiMonitorHwm(env, args.monitorHwm));
  if (Number.isFinite(args.connectConcurrency)) {
    env.PERF_MULTI_CONNECT_CONCURRENCY = String(args.connectConcurrency);
  }
  if (Number.isFinite(args.ioThreads)) {
    env.PERF_IO_THREADS = String(args.ioThreads);
  }
  if (Number.isFinite(args.serverIoThreads)) {
    env.PERF_MULTI_SERVER_IO_THREADS = String(args.serverIoThreads);
  }
  if (Number.isFinite(args.clientIoThreads)) {
    env.PERF_MULTI_CLIENT_IO_THREADS = String(args.clientIoThreads);
  }
  return env;
}

function pinCpuEnabled(args) {
  return Boolean(args.pinCpu || process.env.PERF_TASKSET === '1');
}

function buildPinnedSpawn(command, args, options) {
  if (!pinCpuEnabled(options)) {
    return { command, args };
  }
  if (process.platform !== 'linux') {
    throw new Error('--pin-cpu is only supported on Linux in this runner');
  }
  return {
    command: 'taskset',
    args: ['-c', '0', command, ...args]
  };
}

function resolveSharedStreamClientBinary() {
  if (process.env.PERF_STREAM_CLIENT_BINARY) {
    return process.env.PERF_STREAM_CLIENT_BINARY;
  }
  let cursor = __dirname;
  for (let i = 0; i < 8; i += 1) {
    const candidate = path.join(cursor, 'bindings', 'c', 'build', 'perf', 'perf_stream_client');
    if (require('node:fs').existsSync(candidate)) {
      return candidate;
    }
    const next = path.dirname(cursor);
    if (next === cursor) {
      break;
    }
    cursor = next;
  }
  throw new Error('shared perf_stream_client not found; build bindings/c first');
}

function buildClientSpawn(clientPath, clientArgs, args) {
  if (args.pattern !== 'STREAM') {
    return buildPinnedSpawn(process.execPath, [clientPath, ...clientArgs], args);
  }
  const streamClients = resolveMultiStreamClientCount(args.clients, args.transport);
  const streamCompletionWaitMs = process.env.PERF_MULTI_STREAM_COMPLETION_WAIT_MS
    || process.env.PERF_STREAM_COMPLETION_WAIT_MS
    || (Number.isFinite(args.serverShutdownTimeoutMs)
      ? String(Math.max(0, Math.trunc(args.serverShutdownTimeoutMs)))
      : process.env.PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS
        || process.env.PERF_SERVER_SHUTDOWN_TIMEOUT_MS
        || '5000');
  const streamClientArgs = [
    '--endpoint', clientArgs[1],
    '--transport', args.transport,
    '--pattern', 'STREAM',
    '--ccu', String(streamClients),
    '--sizes', String(args.msgSize),
    '--runs', '1',
    '--duration', String(args.duration),
    '--completion-wait-ms', streamCompletionWaitMs,
    '--send-stop-token', '0',
    '--start-gate', '1'
  ];
  const ioThreads = Number.isFinite(args.clientIoThreads)
    ? args.clientIoThreads
    : args.ioThreads;
  if (Number.isFinite(ioThreads) && ioThreads > 0) {
    streamClientArgs.push('--io-threads', String(ioThreads));
  }
  return buildPinnedSpawn(resolveSharedStreamClientBinary(), streamClientArgs, args);
}

function resolveMultiTimeoutSeconds(args) {
  const override = Number(process.env.PERF_MULTI_TIMEOUT_SECONDS || process.env.PERF_TIMEOUT_SECONDS || 0);
  if (Number.isFinite(override) && override > 0) {
    return Math.trunc(override);
  }
  const duration = Math.max(Number(args.duration) || 0, 1);
  const msgSize = Math.max(Number(args.msgSize) || 0, 64);
  if (args.pattern === 'STREAM' || args.pattern === 'PUBSUB') {
    const latencyDuration = Number(args.latencyDuration ?? duration);
    const drainBudget = args.pattern === 'PUBSUB' ? 2 * MULTI_DRAIN_LIMIT_SECONDS : 0;
    return Math.max(45, Math.floor(duration * 3) + 2 * latencyDuration + 20) + drainBudget;
  }
  const pacedBudget = args.pattern === 'DEALER_DEALER' || args.pattern.endsWith('_SENDSEND')
      || isSocketReqRepPattern(args.pattern)
    ? Number(SETTLE_NS) / 1e9
      + pacedLatencySeconds(duration, args.latencyDuration) + MULTI_DRAIN_LIMIT_SECONDS
    : 0;
  if ((args.transport === 'tls' || args.transport === 'wss') && msgSize >= 131072) {
    return Math.max(90, Math.floor(duration * 6) + 30) + pacedBudget;
  }
  return Math.max(45, Math.floor(duration * 3) + 20) + pacedBudget;
}

function resolveClientReadyTimeoutMs(args) {
  return resolveMultiConnectReadyTimeoutMs(args.connectReadyTimeoutMs);
}

async function coordinateRunnerStart(server, client, args, serverLabel = 'server') {
  if (args.pattern === 'STREAM') {
    writeChildLine(server, `${startLine(args.msgSize)}\n`);
    await waitForExactControlLine(
      server,
      serverStartReadyLine(args.msgSize),
      'SERVER_START_READY,',
      serverLabel,
      resolveClientReadyTimeoutMs(args)
    );
    writeChildLine(client, `${startLine(args.msgSize)}\n`);
    return;
  }
  if (needsRunnerStart(args.pattern)) {
    writeChildLine(server, `${startLine(args.msgSize)}\n`);
    writeChildLine(client, `${startLine(args.msgSize)}\n`);
  }
}

async function spawnMultiPair(serverScript, clientScript, args) {
  const serverPath = path.join(__dirname, serverScript);
  // STREAM has no Node client script: buildClientSpawn spawns the
  // shared C `perf_stream_client` binary instead (parity with cpp/dotnet).
  const clientPath = clientScript ? path.join(__dirname, clientScript) : null;
  const resultLines = [];
  const endpoint = await benchmarkEndpoint(
    args.transport,
    `${String(args.pattern || 'multi').toLowerCase()}-${args.msgSize}`,
    args.serverBindPort
  );
  const serverArgs = [
    '--endpoint', endpoint,
    '--transport', args.transport,
    '--msg-size', String(args.msgSize),
    '--duration', String(args.duration),
    '--clients', String(args.clients)
  ];
  const clientArgs = [...serverArgs];

  const serverSpawn = buildPinnedSpawn(process.execPath, [serverPath, ...serverArgs], args);
  let client: ManagedProcess | null = null;
  const server = spawn(serverSpawn.command, serverSpawn.args, {
    cwd: process.cwd(),
    env: childEnv(args, 'server'),
    stdio: ['pipe', 'pipe', 'pipe'],
    detached: true
  });
  attachProcessCapture(server, resultLines, 'RESULT,', (line) => {
    if (client) forwardMultiPhase(line, 'server', args, server, client);
  });
  try {
    await waitForLine(
      server,
      `READY,${endpoint}`,
      serverScript,
      Number.isFinite(args.serverReadyTimeoutMs) ? args.serverReadyTimeoutMs : 10_000
    );
  } catch (error) {
    await Promise.allSettled([terminateProcessTree(server, 1000)]);
    if (hasAddressInUse(server) && startupBindRetryCount(args) < 3) {
      return spawnMultiPair(serverScript, clientScript, {
        ...args,
        __startupBindRetry: startupBindRetryCount(args) + 1
      });
    }
    const stderr = stderrText(server);
    if (stderr) {
      error.message = `${error.message}\n${stderr}`;
    }
    throw error;
  }
  try {
    const clientSpawn = buildClientSpawn(clientPath, clientArgs, args);
    client = spawn(clientSpawn.command, clientSpawn.args, {
      cwd: process.cwd(),
      env: childEnv(args, 'client'),
      stdio: ['pipe', 'pipe', 'pipe'],
      detached: true
    });
    attachProcessCapture(client, resultLines, 'RESULT,', (line) => {
      forwardMultiPhase(line, 'client', args, server, client);
    });
    if (needsClientReady(args.pattern)) {
      const clientLabel = clientScript || 'perf_stream_client';
      if (args.pattern === 'STREAM') {
        await waitForExactControlLine(
          client,
          clientReadyLine(args.msgSize),
          'CLIENT_READY,',
          clientLabel,
          resolveClientReadyTimeoutMs(args)
        );
      } else {
        await waitForLine(
          client,
          clientReadyLine(args.msgSize),
          clientLabel,
          resolveClientReadyTimeoutMs(args)
        );
      }
    }
    await coordinateRunnerStart(server, client, args, serverScript);
  } catch (error) {
    await Promise.allSettled([
      terminateProcessTree(server, 1000),
      ...(client ? [terminateProcessTree(client, 1000)] : [])
    ]);
    const stderr = [stderrText(server), client && stderrText(client)].filter(Boolean).join('\n');
    if (stderr) {
      error.message = `${error.message}\n${stderr}`;
    }
    throw error;
  }
  const clientTimeoutMs = resolveMultiTimeoutSeconds(args) * 1000;
  const shutdownTimeoutMs = Number.isFinite(args.serverShutdownTimeoutMs)
    ? args.serverShutdownTimeoutMs : 5000;
  const rssGuard = startRssGuard(
    [['server', server], ['client', client]],
    `${args.pattern} ${args.transport} ${args.msgSize}B`
  );

  if (isSocketReqRepPattern(args.pattern)) {
    // PERF_MULTI_TEST_POLICY.md:379-381 / PERF_POLICY.md:483-486: the client
    // reports CLIENT_DONE and keeps its request completion target sockets
    // open. Stop the server, confirm its exit, and only then send STOP to the
    // client (C: bindings/c/perf/run_comparison.py:2653-2658).
    try {
      await Promise.race([
        waitForLine(
          client,
          `CLIENT_DONE,${args.msgSize}`,
          clientScript || 'client',
          clientTimeoutMs
        ),
        rssGuard.promise
      ]);
    } catch (error) {
      rssGuard.stop();
      await Promise.allSettled([
        terminateProcessTree(server, 1000),
        terminateProcessTree(client, 1000)
      ]);
      const stderr = [stderrText(server), stderrText(client)].filter(Boolean).join('\n');
      if (stderr) {
        error.message = `${error.message}\n${stderr}`;
      }
      throw error;
    }
    await flushProcessOutput();
    try {
      await stopServer(server, serverScript, shutdownTimeoutMs);
      writeChildLine(client, 'STOP\n', { end: true });
      const reqRepClientExit = await Promise.race([
        waitForExit(client),
        new Promise((_, reject) => {
          setTimeout(
            () => reject(new Error(`client timeout after ${shutdownTimeoutMs}ms`)),
            shutdownTimeoutMs
          );
        })
      ]);
      if (reqRepClientExit !== 0) {
        const stderr = stderrText(client);
        const error = new Error(`client failed (${clientScript}): ${reqRepClientExit}`);
        if (stderr) {
          error.message = `${error.message}\n${stderr}`;
        }
        throw error;
      }
      await flushProcessOutput();
      const hasResultLines = resultLines.some((line) => line.startsWith('RESULT,'));
      if (!hasResultLines && (hasProtocolUnsupported(client) || hasProtocolUnsupported(server))) {
        resultLines.push(`UNSUPPORTED,current,${args.pattern},${args.transport}`);
      }
      return resultLines;
    } finally {
      rssGuard.stop();
      await Promise.allSettled([
        terminateProcessTree(server, 1000),
        terminateProcessTree(client, 1000)
      ]);
    }
  }

  let clientExitCode;
  let clientTimer: ReturnType<typeof setTimeout>;
  try {
    clientExitCode = await Promise.race([
      waitForExit(client),
      new Promise((_, reject) => {
        clientTimer = setTimeout(
          () => reject(new Error(`client timeout after ${clientTimeoutMs}ms`)), clientTimeoutMs
        );
      }),
      rssGuard.promise
    ]);
  } catch (error) {
    await Promise.allSettled([terminateProcessTree(server, 1000), terminateProcessTree(client, 1000)]);
    const stderr = stderrText(client);
    if (stderr) {
      error.message = `${error.message}\n${stderr}`;
    }
    throw error;
  } finally {
    clearTimeout(clientTimer);
    rssGuard.stop();
  }
  if (clientExitCode !== 0) {
    const stderr = stderrText(client);
    await Promise.allSettled([terminateProcessTree(server, 1000)]);
    const error = new Error(`client failed (${clientScript}): ${clientExitCode}`);
    if (stderr) {
      error.message = `${error.message}\n${stderr}`;
    }
    throw error;
  }
  await flushProcessOutput();

  // C parity: for patterns where the SERVER is the measurer (e.g.
  // DEALER_DEALER after the C-correct role re-alignment — C's
  // perf_multi_dealer_dealer_server.cpp prints RESULT), the sender client
  // exits first while the server is still finishing its measure window +
  // tail drain. The C engine (run_comparison.py) waits for the measuring
  // process to finish; stopping the server on the default short grace
  // would kill it before it emits RESULT. So if no RESULT has been
  // captured yet, wait for the server to emit one (or exit) before
  // shutdown. For client-measurer patterns resultLines already holds the
  // RESULT and this resolves immediately.
  if (!resultLines.some((line) => line.startsWith('RESULT,'))
      && server.exitCode === null && server.signalCode === null) {
    // Poll resultLines; a waiter would consume RESULT before capture stores it.
    // intercept the RESULT line before attachProcessCapture pushes it).
    const resultDeadline = monotonicMs() + clientTimeoutMs;
    while (
      monotonicMs() < resultDeadline
      && !resultLines.some((line) => line.startsWith('RESULT,'))
      && server.exitCode === null && server.signalCode === null
    ) {
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    await flushProcessOutput();
  }

  try {
    await stopServer(server, serverScript, shutdownTimeoutMs);
    await flushProcessOutput();
    const hasResultLines = resultLines.some((line) => line.startsWith('RESULT,'));
    if (!hasResultLines && (hasProtocolUnsupported(client) || hasProtocolUnsupported(server))) {
      resultLines.push(`UNSUPPORTED,current,${args.pattern},${args.transport}`);
    }
    return resultLines;
  } finally {
    await Promise.allSettled([terminateProcessTree(server, 1000), terminateProcessTree(client, 1000)]);
  }
}

module.exports = {
  attachProcessCapture,
  buildClientSpawn,
  clientReadyLine,
  coordinateRunnerStart,
  forwardMultiPhase,
  serverStartReadyLine,
  spawnMultiPair,
  stopServer,
  waitForExactControlLine,
  waitForLine
};
