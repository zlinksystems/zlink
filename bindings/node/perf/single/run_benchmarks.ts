// SPDX-License-Identifier: MPL-2.0

'use strict';

const { execFileSync, spawn } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const {
  defaultSingleMsgSizes,
  defaultSingleTransports,
  DEFAULT_SINGLE_TRANSPORTS,
  MIN_MSG_SIZE,
  integerEnv,
  hasPrimaryMetricsFromResultLines,
  medianMetrics,
  parseCommonArgs,
  parseSingleBatch,
  primaryMetricsFromResultLines,
  resolveSinglePatternNames,
  sleepMillis
} = require('../common/perf_metrics');
const {
  buildSingleOptionItems,
  effectiveOptionLines,
  resultDataLines,
  singleTableHeaderLine,
  singleTableSeparatorLine,
  singleTableRowLine
} = require('../common/perf_c_emitter');
const { retainLatestReports } = require('../common/perf_report');
// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1.
const DEFAULT_TRANSPORT_TRANSITION_MS = 3_000;
// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1.
const SINGLE_WS_TO_INPROC_COOLDOWN_MS = 30_000;
const SOCKET_OPTIONS_PATTERN =
  /^SOCKET_OPTIONS,send_sndhwm=\d+,send_rcvhwm=\d+,recv_sndhwm=\d+,recv_rcvhwm=\d+,batch=([1-9]\d*)$/;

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
  latency_p95?: number;
  latency_p99?: number;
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

function isPlatformSkip(_pattern, transport) {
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
  return Number.isFinite(override) && override > 0 ? override : Math.max(30, duration * 6 + 15);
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
    const socketLines = stderrLines.filter((line) => line.startsWith('SOCKET_OPTIONS,'));
    const socketOptions = socketLines.length === 1 ? SOCKET_OPTIONS_PATTERN.exec(socketLines[0]) : null;
    const detail = stderrLines.find((line) => line && !line.startsWith('SOCKET_OPTIONS,'));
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
  if (process.platform === 'win32' && !options.transportsExplicit && !process.env.PERF_TRANSPORTS) {
    options.transports = options.transports.filter((transport) => transport !== 'ipc');
  }
  requireNumber(options.runs, '--runs', 1);
  requireNumber(options.duration, '--duration', Number.MIN_VALUE, false);
  for (const size of options.msgSizes) {
    requireNumber(size, '--msg-sizes', MIN_MSG_SIZE);
  }
  if (pinCpuEnabled(options) && process.platform !== 'linux') {
    throw new Error('--pin-cpu is only supported on Linux in this runner');
  }
  options.timeoutSeconds = resolveSingleTimeoutSeconds(options.duration);
  const env = buildBinaryEnv(options);
  const failFast = process.env.PERF_FAIL_FAST === '1';
  const socketRecords: string[] = [];
  const batchSizes = new Set<string>();

  // C single TeeStream: the saved report file and stdout receive the
  // EXACT same byte stream. We buffer every emitted line and write the
  // file at the end so node's report is byte-identical to C's.
  const out = [];
  const emit = (line = '') => {
    console.log(line);
    out.push(line);
  };
  // Python `print("\nX")` = blank line then X. emitSection mirrors that.
  const emitSection = (line) => {
    emit('');
    emit(line);
  };

  const optionItems = buildSingleOptionItems({
    runs: options.runs,
    duration: options.duration,
    timeoutSeconds: options.timeoutSeconds,
    patterns: names,
    transports: options.transports,
    msgSizes: options.msgSizes,
    pinCpu: pinCpuEnabled(options),
    env
  });

  // C: print_effective_options does print("\n## Effective Options ...").
  // The report file's first line is therefore an empty line.
  let commit = 'unknown';
  try {
    commit = execFileSync('git', ['rev-parse', '--short', 'HEAD'], {
      cwd: path.resolve(__dirname, '../../../..'),
      encoding: 'utf8'
    }).trim();
  } catch {
    // Keep report generation available outside a Git checkout.
  }
  emit('');
  emit(`META,commit,${commit}`);
  emit(`META,core_source,${process.env.PERF_CORE_SOURCE || 'unknown'}`);
  emit(`META,core_version,${process.env.PERF_CORE_VERSION || 'unknown'}`);
  emit(`META,core_runtime,${process.env.PERF_CORE_RUNTIME || 'unknown'}`);
  emit(`META,node_runtime,${process.versions.node}`);
  if (process.env.ZLINK_PERF_RUNTIME_LIBZLINK) {
    emit(`META,runtime_libzlink,${process.env.ZLINK_PERF_RUNTIME_LIBZLINK}`);
    emit('');
  }
  for (const line of effectiveOptionLines('node', 'single', 'start', optionItems)) {
    emit(line);
  }

  // combo_results keyed (pattern, transport, size) -> ComboRecord.
  const comboResults = new Map();
  const comboKey = (pattern, transport, size) => `${pattern}|${transport}|${size}`;
  const allFailures = [];
  const requestedComboCount = names.length * options.transports.length * options.msgSizes.length;

  const transportTransitionMs = Math.max(
    0, integerEnv('PERF_TRANSPORT_TRANSITION_MS', DEFAULT_TRANSPORT_TRANSITION_MS)
  );
  let previousTransport: string | undefined;
  let tablesEmitted = false;

  for (const name of names) {
    const runner = PATTERNS[name];
    if (!runner) {
      throw new Error(`unsupported single pattern: ${name}`);
    }
    const transports: string[] = options.transports;
    const sizes: number[] = options.msgSizes;

    if (tablesEmitted) {
      emit('');
      emit('===============================================================================');
      emit('');
    }
    emit(`## PATTERN: ${name} (${name.endsWith('_REQREP') ? 'request/reply' : 'one-way'})`);
    tablesEmitted = true;

    if (transports.length === 0) {
      emit(`  Skipping ${name}: no matching transports.`);
      continue;
    }
    if (sizes.length === 0) {
      emit(`  Skipping ${name}: no message sizes configured.`);
      continue;
    }

    emit(`  > Benchmarking current for ${name}...`);

    for (const transport of transports) {
      if (isPlatformSkip(name, transport)) {
        emit(`    Skipping ${transport}: unavailable on Windows.`);
        for (const size of sizes) comboResults.set(comboKey(name, transport, size), { status: 'skip' });
        continue;
      }

      if (previousTransport !== undefined && previousTransport !== transport) {
        const cooldownMs = transport === 'inproc' && (previousTransport === 'ws' || previousTransport === 'wss')
          ? Math.max(transportTransitionMs, SINGLE_WS_TO_INPROC_COOLDOWN_MS) : transportTransitionMs;
        if (cooldownMs > 0) {
          emit(`    [transport cooldown ${cooldownMs}ms]`);
          await sleepMillis(cooldownMs);
        }
      }
      previousTransport = transport;
      emit(`    Testing ${transport}:`);

      const showRunLabels = options.runs > 1;
      if (!showRunLabels) {
        emit(`      ${singleTableHeaderLine()}`);
        emit(`      ${singleTableSeparatorLine()}`);
      }

      const samples = new Map<number, PerfMetrics[]>(sizes.map((size) => [size, []]));
      const failedSizes = new Map();
      const failedRecords = new Map();
      let transportUnsupported = false;

      for (let run = 0; run < options.runs && !transportUnsupported; run += 1) {
        let rowIndent = '      ';
        if (showRunLabels) {
          emit(`      run ${run + 1}/${options.runs}:`);
          emit(`        ${singleTableHeaderLine()}`);
          emit(`        ${singleTableSeparatorLine()}`);
          rowIndent = '        ';
        }
        let aborted = false;
        for (let sizeIdx = 0; sizeIdx < sizes.length; sizeIdx += 1) {
          const msgSize = sizes[sizeIdx];
          let metrics: PerfMetrics;
          try {
            const { lines, socketOptions, failure } = await runSingleCase(runner.script, transport, msgSize, options, env);
            if (socketOptions) {
              socketRecords.push(`${name} current ${transport} ${msgSize}B run=${run + 1}: ${socketOptions[0]}`);
              batchSizes.add(socketOptions[1]);
            }
            if (failure) throw new Error(failure);
            if (isUnsupportedLines(lines) && !hasPrimaryMetricsFromResultLines(name, msgSize, lines)) {
              transportUnsupported = true;
              for (const remain of sizes.slice(sizeIdx)) {
                emit(`${rowIndent}${singleTableRowLine(remain, 'unsupported', null, name)}`);
              }
              break;
            }
            if (!socketOptions) throw new Error('missing or malformed SOCKET_OPTIONS');
            const resultPrefix = `RESULT,current,${name},${transport},${msgSize},`;
            const resultLines = lines.filter((line) => line.startsWith('RESULT,'));
            if (resultLines.length !== 5 || resultLines.some((line) =>
              !line.startsWith(resultPrefix) || !line.slice(line.lastIndexOf(',') + 1).trim())) {
              throw new Error('missing or malformed RESULT lines');
            }
            metrics = primaryMetricsFromResultLines(name, msgSize, resultLines);
            if (!Object.values(metrics).every(Number.isFinite)) {
              throw new Error('non-finite RESULT metric');
            }
          } catch (error) {
            const reason = errorText(error);
            failedSizes.set(msgSize, reason);
            allFailures.push([name, transport, msgSize, reason]);
            const rec = { status: 'fail' };
            failedRecords.set(msgSize, rec);
            emit(`${rowIndent}${singleTableRowLine(msgSize, 'fail', rec, name)}`);
            if (failFast) {
              aborted = true;
              break;
            }
            continue;
          }
          samples.get(msgSize).push(metrics);
          emit(`${rowIndent}${singleTableRowLine(msgSize, 'success', {
            throughput: metrics.throughput,
            bandwidth: metrics.bandwidth,
            latency: metrics.latency,
            latency_p95: metrics.latency_p95,
            latency_p99: metrics.latency_p99
          }, name)}`);
        }
        if (aborted) {
          break;
        }
      }

      if (transportUnsupported) {
        for (const size of sizes) {
          comboResults.set(comboKey(name, transport, size), { status: 'unsupported' });
        }
      } else {
        for (const size of sizes) {
          const list = samples.get(size);
          if (failedSizes.has(size) || !list || list.length === 0) {
            comboResults.set(
              comboKey(name, transport, size),
              failedRecords.get(size) || { status: 'fail' }
            );
            if (!failedSizes.has(size)) {
              allFailures.push([name, transport, size, 'no_data']);
            }
            continue;
          }
          const merged = medianMetrics(list);
          comboResults.set(comboKey(name, transport, size), {
            status: 'success',
            throughput: merged.throughput,
            bandwidth: merged.bandwidth,
            latency: merged.latency,
            latency_p95: merged.latency_p95,
            latency_p99: merged.latency_p99
          });
        }
      }

      if (showRunLabels) {
        emit('      median:');
        emit(`        ${singleTableHeaderLine()}`);
        emit(`        ${singleTableSeparatorLine()}`);
        for (const size of sizes) {
          const record = comboResults.get(comboKey(name, transport, size));
          if (record && record.status === 'success') {
            emit(`        ${singleTableRowLine(size, 'success', record, name)}`);
          } else if (record && record.status === 'unsupported') {
            emit(`        ${singleTableRowLine(size, 'unsupported', null, name)}`);
          } else {
            emit(`        ${singleTableRowLine(size, 'fail', record, name)}`);
          }
        }
      }

      emit(`    Testing ${transport}: Done`);
      if (failFast && allFailures.length > 0) {
        break;
      }
    }

    if (failFast && allFailures.length > 0) {
      break;
    }
  }

  if (allFailures.length > 0) {
    emitSection('## Failures');
    for (const [pattern, transport, size, reason] of allFailures) {
      emit(`- ${pattern} current ${transport} ${size}B: ${reason}`);
    }
  }

  emitSection('## Socket Options');
  for (const record of socketRecords) emit(`- ${record}`);

  let unsupportedComboCount = 0;
  let skipComboCount = 0;
  let actualResultLines = 0;
  const successRecords = [];
  for (const [key, record] of comboResults) {
    if (record.status === 'unsupported') {
      unsupportedComboCount += 1;
    } else if (record.status === 'skip') {
      skipComboCount += 1;
    } else if (record.status === 'success') {
      actualResultLines += 5;
      const [pattern, transport, size] = key.split('|');
      successRecords.push({
        pattern,
        transport,
        size: Number(size),
        throughput: record.throughput,
        bandwidth: record.bandwidth,
        latency: record.latency,
        latency_p95: record.latency_p95,
        latency_p99: record.latency_p99
      });
    }
  }
  const expectedResultLines = Math.max(
    0,
    (requestedComboCount - unsupportedComboCount - skipComboCount) * 5
  );
  const status = expectedResultLines === actualResultLines ? 'complete' : 'partial';

  emit('');
  const resultOptions = optionItems.map(([key, value]) =>
    [key, key === 'batch' ? [...batchSizes].join(',') || 'unavailable' : value]);
  for (const line of effectiveOptionLines('node', 'single', 'result', resultOptions)) {
    emit(line);
  }
  if (successRecords.length > 0) {
    emitSection('## Result Data');
    for (const line of resultDataLines(successRecords)) {
      emit(line);
    }
  }
  const unsupportedTransports = new Set<string>();
  for (const [key, record] of comboResults) {
    if (record.status !== 'unsupported') continue;
    const [pattern, transport] = key.split('|');
    unsupportedTransports.add(`UNSUPPORTED,current,${pattern},${transport}`);
  }
  for (const line of unsupportedTransports) emit(line);
  emitSection('## Completion');
  emit(`- success: ${successRecords.length}`);
  emit(`- unsupported: ${unsupportedComboCount}`);
  emit(`- skip: ${skipComboCount}`);
  emit(`- fail: ${(expectedResultLines - actualResultLines) / 5}`);
  emit(`- status: ${status}`);
  emit(`- expected_result_lines: ${expectedResultLines}`);
  emit(`- actual_result_lines: ${actualResultLines}`);

  const reportDir = path.join(options.resultsDir, 'single', 'report');
  fs.mkdirSync(reportDir, { recursive: true });
  const stamp = formatStamp(new Date());
  const tag = options.resultsTag ? `_${sanitizeTag(options.resultsTag)}` : '';
  const resultFile = path.join(
    reportDir,
    `perf_node_single_${platformTag()}_${stamp}${tag}.txt`
  );
  emit('');
  emit(`Saved result file: ${resultFile} (status=${status})`);

  fs.writeFileSync(resultFile, `${out.join('\n')}\n`, 'utf8');
  retainLatestReports(reportDir, 'node', 'single');
  if (options.output) {
    fs.writeFileSync(options.output, `${out.join('\n')}\n`, 'utf8');
  }

  if (status !== 'complete') {
    process.exitCode = 1;
  }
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
