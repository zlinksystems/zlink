// SPDX-License-Identifier: MPL-2.0

'use strict';

const { spawn, spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const {
  defaultSingleMsgSizes,
  defaultSingleTransports,
  DEFAULT_SINGLE_TRANSPORTS,
  MIN_MSG_SIZE,
  SINGLE_WARMUP_MS,
  integerEnv,
  hasPrimaryMetricsFromResultLines,
  parseCommonArgs,
  parseSingleBatch,
  primaryMetricsFromResultLines,
  resolveSinglePatternNames,
  singleSocketTimeoutMs,
  sleepMillis
} = require('../common/perf_metrics');
const { retainLatestReports } = require('../common/perf_report');
// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1.
const DEFAULT_TRANSPORT_TRANSITION_MS = 3_000;
// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1.
const SINGLE_WS_TO_INPROC_COOLDOWN_MS = 30_000;

const PATTERNS = {
  PAIR: { script: 'perf_pair.js' },
  PUBSUB: { script: 'perf_pubsub.js' },
  DEALER_DEALER: { script: 'perf_dealer_dealer.js' },
  DEALER_ROUTER: { script: 'perf_dealer_router.js' },
  DEALER_ROUTER_REQREP: { script: 'perf_dealer_router_reqrep.js' },
  ROUTER_ROUTER: { script: 'perf_router_router.js' },
  ROUTER_ROUTER_REQREP: { script: 'perf_router_router_reqrep.js' }
};

interface PerfMetrics {
  throughput: number;
  bandwidth: number;
  latency: number;
  latency_p95: number;
  latency_p99: number;
}

function usage() {
  console.log(`Usage: bindings/node/perf/run_benchmarks.sh [options]

Measure current zlink Node single-pattern performance.

Options:
  -h, --help            Show this help.
  --pattern NAME        Pattern list (comma-separated) or ALL.
  --build-dir PATH      Unsupported: Node artifacts use fixed package paths.
  --reuse-build         Reuse existing fixed Node outputs; skip rebuild.
  --clean-build         Remove TypeScript and native build outputs, then rebuild.
  --results-dir PATH    Override result root directory.
  --results-tag NAME    Optional tag in saved result filename.
  --output PATH         Tee final rendered output to a file.
  --runs N              Iterations per configuration (default: 1).
  --duration N          Override single duration seconds (default: 5).
  --msg-sizes LIST      Comma-separated sizes (default: policy size set).
  --transports LIST     Comma-separated transports (default: policy transport set).
  --pin-cpu             Pin child benchmark processes to CPU 0 on Linux.
  --io-threads N        Override PERF_IO_THREADS for child cases.
  --batch N             Override PERF_SINGLE_BATCH.
  --hwm N               Override PERF_SINGLE_HWM.
  --send-hwm N          Override PERF_SINGLE_SNDHWM.
  --recv-hwm N          Override PERF_SINGLE_RCVHWM.
  --buf SIZE            Override both PERF_SINGLE_SNDBUF and PERF_SINGLE_RCVBUF.
  --sndbuf SIZE         Override PERF_SINGLE_SNDBUF.
  --rcvbuf SIZE         Override PERF_SINGLE_RCVBUF.
Notes:
  - See doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 and §7.1 for batch
    defaults, warmup, and transport cooldown.
  - HWM and buffer overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1.
    Nonnegative socket buffer sizes are unavailable in the Node binding.
  - result is saved under perf/results/single/report/ as
    perf_node_single_<platform>_YYYYMMDD_HHMMSS[_<tag>].txt.`);
}

function pinCpuEnabled(options) {
  return Boolean(options.pinCpu || process.env.PERF_TASKSET === '1');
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

function isPlatformSkip(transport: string) {
  return process.platform === 'win32' && transport === 'ipc';
}

function isUnsupportedLines(lines) {
  return lines.some((line) => line === 'UNSUPPORTED' || line.startsWith('UNSUPPORTED,'));
}

function errorText(error) {
  return String(error && error.message ? error.message : error);
}

function requireNumber(value: number, label: string, minimum: number, integer = true) {
  if (!Number.isFinite(value) || value < minimum || (integer && !Number.isSafeInteger(value))) {
    throw new Error(`${label} must be ${integer ? 'an integer' : 'a number'} >= ${minimum}`);
  }
  return value;
}

function socketBufferBytes(value: string, label: string) {
  const match = /^(-1|[0-9]+)([km]?)$/i.exec(value.trim());
  if (!match || (match[1] === '-1' && match[2])) {
    throw new Error(`${label} must be -1 or a byte count (optional K or M suffix)`);
  }
  const scale = { '': 1, k: 1024, m: 1024 * 1024 }[match[2].toLowerCase()];
  return requireNumber(Number(match[1]) * scale, label, -1);
}

function buildBinaryEnv(options): NodeJS.ProcessEnv {
  const batch = parseSingleBatch(options.batch ?? process.env.PERF_SINGLE_BATCH);
  const manual = process.env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES === '1';
  if (!manual && [options.hwm, options.sendHwm, options.recvHwm, options.buffer, options.sndbuf, options.rcvbuf]
    .some((value) => value !== undefined)) {
    throw new Error('socket overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1');
  }
  const hwm = manual ? requireNumber(options.hwm ?? integerEnv('PERF_SINGLE_HWM', 0), '--hwm', 0) : 0;
  const sendHwm = manual
    ? requireNumber(options.sendHwm ?? integerEnv('PERF_SINGLE_SNDHWM', hwm), '--send-hwm', 0) : 0;
  const recvHwm = manual
    ? requireNumber(options.recvHwm ?? integerEnv('PERF_SINGLE_RCVHWM', hwm), '--recv-hwm', 0) : 0;
  const sendBuffer = manual
    ? socketBufferBytes(options.sndbuf ?? options.buffer ?? process.env.PERF_SINGLE_SNDBUF ?? '-1', '--sndbuf') : -1;
  const recvBuffer = manual
    ? socketBufferBytes(options.rcvbuf ?? options.buffer ?? process.env.PERF_SINGLE_RCVBUF ?? '-1', '--rcvbuf') : -1;
  return {
    ...process.env,
    PERF_SINGLE_DURATION_SECONDS: String(options.duration),
    PERF_SINGLE_BATCH: batch === undefined ? '' : String(batch),
    PERF_SINGLE_HWM: String(hwm),
    PERF_SINGLE_SNDHWM: String(sendHwm),
    PERF_SINGLE_RCVHWM: String(recvHwm),
    PERF_SINGLE_SNDBUF: String(sendBuffer),
    PERF_SINGLE_RCVBUF: String(recvBuffer),
    PERF_IO_THREADS: String(requireNumber(options.ioThreads ?? integerEnv('PERF_IO_THREADS', 1), '--io-threads', 1))
  };
}

function resolveSingleTimeoutSeconds(duration: number) {
  const override = Number(process.env.PERF_SINGLE_TIMEOUT_SECONDS || 0);
  if (Number.isFinite(override) && override > 0) {
    return Math.trunc(override);
  }
  return Math.max(30, Math.ceil(duration * 6) + 15);
}

async function runSingleCase(scriptName, transport, msgSize, options, env) {
  const scriptPath = path.join(__dirname, scriptName);
  const spawnSpec = buildPinnedSpawn(
    process.execPath,
    [scriptPath, 'current', transport, String(msgSize)],
    options
  );
  const child = spawn(
    spawnSpec.command,
    spawnSpec.args,
    {
      cwd: process.cwd(),
      env,
      stdio: ['ignore', 'pipe', 'pipe']
    }
  );
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8').on('data', (chunk) => { stdout += chunk; });
  child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });

  let timedOut = false;
  let forceKill: ReturnType<typeof setTimeout> | undefined;
  const timeoutMs = options.timeoutSeconds * 1000;
  const timeout = setTimeout(() => {
    timedOut = true;
    child.kill('SIGTERM');
    forceKill = setTimeout(() => child.kill('SIGKILL'), 1000).unref();
  }, timeoutMs);

  try {
    const exitCode = await new Promise<number>((resolve, reject) => {
      child.once('error', reject);
      child.once('close', (code) => resolve(code ?? 1));
    });
    const stderrLines = stderr.trim().split(/\r?\n/);
    const isSocketOption = (line: string) => line === 'SOCKET_OPTIONS' || line.startsWith('SOCKET_OPTIONS,');
    const socketOptions = stderrLines.filter(isSocketOption);
    const detail = stderrLines.find((line) => line && !isSocketOption(line));
    const lines = stdout.trim().split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
    const failure = timedOut ? `timeout after ${timeoutMs}ms`
      : exitCode !== 0 ? `rc=${exitCode}${detail ? ` ${detail}` : ''}` : undefined;
    return { lines, socketOptions, failure };
  } finally {
    clearTimeout(timeout);
    clearTimeout(forceKill);
  }
}

async function main() {
  const options = parseCommonArgs(process.argv.slice(2), {
    pattern: 'ALL',
    duration: Number(process.env.PERF_SINGLE_DURATION_SECONDS ?? 5),
    msgSizes: defaultSingleMsgSizes(),
    resultsDir: path.join(process.cwd(), 'perf', 'results'),
    transports: defaultSingleTransports()
  });

  if (options.helpRequested) {
    usage();
    return;
  }

  const names = [...new Set<string>(resolveSinglePatternNames(options.pattern))];
  options.msgSizes = [...new Set<number>(options.msgSizes)];
  options.transports = [...new Set<string>(options.transports)];
  options.transports = options.transports.filter((transport) => DEFAULT_SINGLE_TRANSPORTS.includes(transport));
  requireNumber(options.runs, '--runs', 1);
  requireNumber(options.duration, '--duration', Number.MIN_VALUE, false);
  for (const size of options.msgSizes) {
    requireNumber(size, '--msg-sizes', MIN_MSG_SIZE);
  }
  if (pinCpuEnabled(options) && process.platform !== 'linux') {
    throw new Error('--pin-cpu is only supported on Linux in this runner');
  }
  options.timeoutSeconds = resolveSingleTimeoutSeconds(options.duration);
  const sendTimeout = singleSocketTimeoutMs('PERF_SINGLE_SNDTIMEO_MS');
  const recvTimeout = singleSocketTimeoutMs('PERF_SINGLE_RCVTIMEO_MS');
  const pubsubRecvTimeout = singleSocketTimeoutMs('PERF_SINGLE_PUBSUB_RCVTIMEO_MS', recvTimeout);
  const env = buildBinaryEnv(options);
  const runtimePath = env.PERF_CORE_RUNTIME || env.ZLINK_LIBRARY_PATH;
  const coreRuntime = runtimePath ? path.resolve(runtimePath) : '';
  const repoRoot = path.resolve(__dirname, '../../../../..');
  const renderer = path.join(repoRoot, 'bindings/python/perf/perf_report.py');
  fs.accessSync(renderer, fs.constants.R_OK);
  const failFast = process.env.PERF_FAIL_FAST === '1';
  const startedAt = performance.now();
  const metricRows: string[] = [];
  const caseRows: string[] = [];
  const socketRows: string[] = [];

  const transportTransitionMs = Math.max(
    0, integerEnv('PERF_TRANSPORT_TRANSITION_MS', DEFAULT_TRANSPORT_TRANSITION_MS)
  );
  let previousTransport: string | undefined;
  let stopped = false;
  const transports: string[] = options.transports;
  const sizes: number[] = options.msgSizes;

  for (const name of names) {
    const runner = PATTERNS[name];
    if (!runner) {
      throw new Error(`unsupported single pattern: ${name}`);
    }
    for (const transport of transports) {
      if (isPlatformSkip(transport)) {
        for (const size of sizes) {
          caseRows.push(`${name},${transport},${size},skip,unavailable on Windows`);
        }
        continue;
      }
      if (stopped) {
        for (const size of sizes) {
          caseRows.push(`${name},${transport},${size},fail,no_data`);
        }
        continue;
      }

      if (previousTransport !== undefined && previousTransport !== transport) {
        const cooldownMs = transport === 'inproc' && (previousTransport === 'ws' || previousTransport === 'wss')
          ? Math.max(transportTransitionMs, SINGLE_WS_TO_INPROC_COOLDOWN_MS) : transportTransitionMs;
        if (cooldownMs > 0) {
          console.error(`    [transport cooldown ${cooldownMs}ms]`);
          await sleepMillis(cooldownMs);
        }
      }
      previousTransport = transport;

      const samples = new Map<number, PerfMetrics[]>(sizes.map((size) => [size, []]));
      const failures = new Map<number, string>();
      let transportUnsupported = false;

      runs: for (let run = 1; run <= options.runs; run += 1) {
        for (const size of sizes) {
          try {
            const { lines, socketOptions, failure } = await runSingleCase(runner.script, transport, size, options, env);
            for (const socketOption of socketOptions) {
              socketRows.push(`${name},${transport},${size},${run},${socketOption}`);
            }
            if (failure) throw new Error(failure);
            if (isUnsupportedLines(lines) && !hasPrimaryMetricsFromResultLines(name, size, lines)) {
              transportUnsupported = true;
              break runs;
            }
            const resultPrefix = `RESULT,current,${name},${transport},${size},`;
            const resultLines = lines.filter((line) => line.startsWith('RESULT,'));
            if (resultLines.length !== 5 || resultLines.some((line) =>
              !line.startsWith(resultPrefix) || !line.slice(line.lastIndexOf(',') + 1).trim())) {
              throw new Error('missing or malformed RESULT lines');
            }
            const metrics: PerfMetrics = primaryMetricsFromResultLines(name, size, resultLines);
            if (!Object.values(metrics).every(Number.isFinite)) {
              throw new Error('non-finite RESULT metric');
            }
            samples.get(size).push(metrics);
          } catch (error) {
            failures.set(size, errorText(error));
            if (failFast) {
              stopped = true;
              break runs;
            }
          }
        }
      }

      for (const size of sizes) {
        const key = `${name},${transport},${size}`;
        if (transportUnsupported) {
          caseRows.push(`${key},unsupported,`);
          continue;
        }
        const sizeSamples = samples.get(size);
        if (failures.has(size) || sizeSamples.length !== options.runs) {
          const reason = failures.get(size) ?? 'no_data';
          caseRows.push(`${key},fail,"${reason.replace(/"/g, '""')}"`);
          continue;
        }
        caseRows.push(`${key},success,`);
        for (const [runIndex, metrics] of sizeSamples.entries()) {
          for (const [metric, value] of Object.entries(metrics)) {
            metricRows.push(`${key},${runIndex + 1},${metric},${value}`);
          }
        }
      }
    }
  }

  const reportDir = path.resolve(options.resultsDir, 'single', 'report');
  fs.mkdirSync(reportDir, { recursive: true });
  const stamp = formatStamp(new Date());
  const tag = options.resultsTag ? `_${sanitizeTag(options.resultsTag)}` : '';
  const resultFile = path.join(
    reportDir,
    `perf_node_single_${platformTag()}_${stamp}${tag}.txt`
  );

  const inputDir = fs.mkdtempSync(path.join(os.tmpdir(), 'zlink-node-single-'));
  try {
    const metrics = writeCsv(inputDir, 'metrics.csv', metricRows);
    const cases = writeCsv(inputDir, 'cases.csv', caseRows);
    const socketOptions = writeCsv(inputDir, 'socket-options.csv', socketRows);
    const args = [
      renderer, 'render-single',
      '--metrics', metrics,
      '--cases', cases,
      '--socket-options', socketOptions,
      '--report', resultFile,
      '--lang', 'node',
      '--patterns', names.join(','),
      '--transports', transports.join(','),
      '--msg-sizes', sizes.join(','),
      '--runs', String(options.runs),
      '--duration', String(options.duration),
      '--sndtimeo-ms', String(sendTimeout),
      '--rcvtimeo-ms', String(recvTimeout),
      '--pubsub-rcvtimeo-ms', String(pubsubRecvTimeout),
      '--warmup-ms', String(SINGLE_WARMUP_MS),
      '--timeout-seconds', String(options.timeoutSeconds),
      '--core-runtime', coreRuntime,
      '--results-tag', options.resultsTag,
      '--elapsed-seconds', String((performance.now() - startedAt) / 1000),
      '--fail-fast', failFast ? '1' : '0',
      '--pin-cpu', pinCpuEnabled(options) ? '1' : '0',
      '--io-threads', env.PERF_IO_THREADS,
      '--hwm', env.PERF_SINGLE_HWM,
      '--send-hwm', env.PERF_SINGLE_SNDHWM,
      '--recv-hwm', env.PERF_SINGLE_RCVHWM,
      '--sndbuf', env.PERF_SINGLE_SNDBUF,
      '--rcvbuf', env.PERF_SINGLE_RCVBUF
    ];
    if (env.PERF_SINGLE_BATCH) args.push('--batch', env.PERF_SINGLE_BATCH);
    if (env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES === '1') {
      args.push('--allow-manual-socket-overrides');
    }
    if (options.output) args.push('--output', path.resolve(options.output));
    const result = spawnSync('python3', args, {
      cwd: repoRoot,
      env: { ...process.env, PERF_CORE_RUNTIME: coreRuntime || undefined },
      stdio: 'inherit'
    });
    if (result.error) throw result.error;
    if (result.status === 0 || result.status === 1) {
      retainLatestReports(reportDir, 'node', 'single');
    }
    if (result.status === 0 && metricRows.length === 0) {
      console.error('Error: no single benchmark cases were measured. Select a supported pattern and transport.');
      process.exitCode = 1;
    } else {
      process.exitCode = result.status ?? 1;
    }
  } finally {
    fs.rmSync(inputDir, { recursive: true, force: true });
  }
}

function writeCsv(directory: string, filename: string, rows: string[]) {
  const file = path.join(directory, filename);
  fs.writeFileSync(file, rows.length ? rows.join('\n') + '\n' : '', 'utf8');
  return file;
}

function formatStamp(date) {
  const pad = (value) => String(value).padStart(2, '0');
  return (
    `${date.getFullYear()}${pad(date.getMonth() + 1)}${pad(date.getDate())}`
    + `_${pad(date.getHours())}${pad(date.getMinutes())}${pad(date.getSeconds())}`
  );
}

function sanitizeTag(value) {
  return String(value).trim().replace(/[^a-zA-Z0-9._-]+/g, '_');
}

function platformTag() {
  if (process.platform === 'win32') {
    return 'windows';
  }
  if (process.platform === 'darwin') {
    return 'macos';
  }
  return 'linux';
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
