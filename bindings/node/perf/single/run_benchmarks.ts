// SPDX-License-Identifier: MPL-2.0

'use strict';

const fs = require('node:fs');
const path = require('node:path');
const {
  defaultSingleMsgSizes,
  defaultSingleTransports,
  DEFAULT_SINGLE_TRANSPORTS,
  integerEnv,
  parseCommonArgs,
  parseSingleBatch,
  resolveSinglePatternNames
} = require('../common/perf_args');
const { medianMetrics, primaryMetricsFromResultLines } = require('../common/perf_measurement');
const {
  effectiveOptionLines,
  resultDataLines,
  singleTableHeaderLine,
  singleTableSeparatorLine,
  singleTableRowLine
} = require('../common/perf_c_emitter');
const { retainLatestReports } = require('../common/perf_report');

const PATTERNS = new Map([
  ['PAIR', 'perf_pair.js'],
  ['PUBSUB', 'perf_pubsub.js'],
  ['DEALER_DEALER', 'perf_dealer_dealer.js'],
  ['DEALER_ROUTER', 'perf_dealer_router.js'],
  ['ROUTER_ROUTER', 'perf_router_router.js'],
  ['DEALER_ROUTER_REQREP', 'perf_dealer_router_reqrep.js'],
  ['ROUTER_ROUTER_REQREP', 'perf_router_router_reqrep.js']
]);

interface PerfMetrics {
  throughput: number;
  bandwidth: number;
  latency: number;
  latency_p95: number;
  latency_p99: number;
}

type CaseStatus = 'success' | 'fail' | 'skip' | 'unsupported';

interface TransportPlan {
  name: string;
  unavailable?: 'skip' | 'unsupported';
  runs: number[][];
}

interface SinglePlan {
  patterns: { name: string; transports: TransportPlan[] }[];
  sizes: number[];
  runs: number;
  resultsDir: string;
  resultsTag: string;
  output: string;
  caseEnv: Record<string, string>;
  timeout: number;
  pinCpu: boolean;
  transition: number;
  failFast: boolean;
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
  --duration N          Active window in seconds (default: 5).
  --msg-sizes LIST      Comma-separated sizes (default: 64,256,1024,4096,16384,65536).
  --transports LIST     Comma-separated transports (default: policy transport set).
  --pin-cpu             Pin case processes to CPU 0 on Linux.
  --io-threads N        Override Core I/O threads (default: 1).
  --batch N             Override the batch size (env: PERF_SINGLE_BATCH).
  --hwm N               Set the common socket HWM (default: 0).
  --send-hwm N          Set SNDHWM (default: --hwm).
  --recv-hwm N          Set RCVHWM (default: --hwm).
  --buf SIZE            Set both OS socket buffers (default: -1).
  --sndbuf SIZE         Set SNDBUF (default: --buf).
  --rcvbuf SIZE         Set RCVBUF (default: --buf).

Each case runs in a fresh Node process on its main thread. After readiness
(and the PUBSUB settle), the same batch loop runs for 1000 ms of warmup and
the active window. The last batch finishes before the process exits.

The one-way batch defaults to min(1024, max(1, floor(4 MiB / message size))).
Request/reply (REQREP) supports the following sizes and defaults:
  Message size (B)    64    256    1024    4096    16384    65536
  Batch size        1024   1024    1024     466        7        1
The report lists the batch size used by each case under Socket Options.
Request completion is bounded by the requester's RCVTIMEO
(PERF_SINGLE_RCVTIMEO_MS, default 200 ms).

--batch takes precedence over PERF_SINGLE_BATCH. --duration takes precedence
over PERF_SINGLE_DURATION_SECONDS. HWM and socket buffer overrides require
PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1. Node's public socket options
support HWM. A nonnegative OS socket buffer override fails explicitly.
Reports are saved under perf/results/single/report/ by default.`);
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

function makePlan(options): SinglePlan {
  const names = [...new Set<string>(resolveSinglePatternNames(options.pattern))];
  const transports = [...new Set<string>(options.transports)];
  const sizes = [...new Set<number>(options.msgSizes)];
  const runs = requireNumber(options.runs, '--runs', 1);
  const duration = requireNumber(options.duration, '--duration', Number.MIN_VALUE, false);
  const pinCpu = options.pinCpu || process.env.PERF_TASKSET === '1';
  if (pinCpu && process.platform !== 'linux') {
    throw new Error('--pin-cpu is only supported on Linux in this runner');
  }
  for (const size of sizes) {
    requireNumber(size, '--msg-sizes', 29);
  }
  const batch = parseSingleBatch(options.batch ?? process.env.PERF_SINGLE_BATCH);

  const manual = process.env.PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES === '1';
  if (!manual && [options.hwm, options.sendHwm, options.recvHwm, options.buffer, options.sndbuf, options.rcvbuf]
    .some((value) => value !== undefined)) {
    throw new Error('socket overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1');
  }
  const hwm = manual
    ? requireNumber(options.hwm ?? integerEnv('PERF_SINGLE_HWM', 0), '--hwm', 0) : 0;
  const sendHwm = manual
    ? requireNumber(options.sendHwm ?? integerEnv('PERF_SINGLE_SNDHWM', hwm), '--send-hwm', 0) : 0;
  const recvHwm = manual
    ? requireNumber(options.recvHwm ?? integerEnv('PERF_SINGLE_RCVHWM', hwm), '--recv-hwm', 0) : 0;
  const sendBuffer = manual
    ? socketBufferBytes(options.sndbuf ?? options.buffer ?? process.env.PERF_SINGLE_SNDBUF ?? '-1', '--sndbuf') : -1;
  const recvBuffer = manual
    ? socketBufferBytes(options.rcvbuf ?? options.buffer ?? process.env.PERF_SINGLE_RCVBUF ?? '-1', '--rcvbuf') : -1;
  const timeout = Number(process.env.PERF_SINGLE_TIMEOUT_SECONDS || 0);

  let id = 0;
  const patterns = names.map((name) => {
    if (!PATTERNS.has(name)) {
      throw new Error(`unsupported single pattern: ${name}`);
    }
    return { name, transports: transports.map((transport): TransportPlan => {
      if (!DEFAULT_SINGLE_TRANSPORTS.includes(transport)) {
        return { name: transport, unavailable: 'unsupported', runs: [] };
      }
      if (process.platform === 'win32' && transport === 'ipc') {
        return { name: transport, unavailable: 'skip', runs: [] };
      }
      return { name: transport, runs: Array.from({ length: runs }, () => sizes.map(() => ++id)) };
    }) };
  });

  return {
    patterns,
    sizes,
    runs,
    resultsDir: options.resultsDir,
    resultsTag: options.resultsTag,
    output: options.output,
    timeout: Number.isFinite(timeout) && timeout > 0 ? timeout : Math.max(30, duration * 6 + 15),
    pinCpu,
    transition: Math.max(0, integerEnv('PERF_TRANSPORT_TRANSITION_MS', 3000)) / 1000,
    failFast: process.env.PERF_FAIL_FAST === '1',
    caseEnv: {
      PERF_SINGLE_DURATION_SECONDS: String(duration),
      PERF_SINGLE_BATCH: batch === undefined ? '' : String(batch),
      PERF_IO_THREADS: String(requireNumber(options.ioThreads ?? integerEnv('PERF_IO_THREADS', 1),
        '--io-threads / PERF_IO_THREADS', 1)),
      PERF_SINGLE_HWM: String(hwm),
      PERF_SINGLE_SNDHWM: String(sendHwm),
      PERF_SINGLE_RCVHWM: String(recvHwm),
      PERF_SINGLE_SNDBUF: String(sendBuffer),
      PERF_SINGLE_RCVBUF: String(recvBuffer)
    }
  };
}

function writePlan(plan: SinglePlan, directory: string) {
  const rows = [];
  for (const { name, transports } of plan.patterns) {
    let previousTransport;
    for (const { name: transport, runs } of transports) {
      for (const ids of runs) {
        for (const [index, id] of ids.entries()) {
          const pause = previousTransport && previousTransport !== transport ? plan.transition : 0;
          rows.push([id, name, PATTERNS.get(name), transport, plan.sizes[index], pause, plan.timeout,
            Number(plan.pinCpu), Number(plan.failFast)].join('\t'));
          previousTransport = transport;
        }
      }
    }
  }
  fs.writeFileSync(path.join(directory, 'plan.json'), JSON.stringify(plan));
  fs.writeFileSync(path.join(directory, 'cases'), rows.length ? `${rows.join('\n')}\n` : '');
  const overrides = Object.entries(plan.caseEnv).map(([name, value]) => `${name}=${value}`);
  fs.writeFileSync(path.join(directory, 'env'), `${overrides.join('\n')}\n`);
}

function caseOutcome(directory: string, id: number, pattern: string, transport: string, size: number) {
  const prefix = path.join(directory, String(id));
  if (!fs.existsSync(`${prefix}.rc`)) {
    return { failure: 'not run (fail-fast)' };
  }
  const rc = Number(fs.readFileSync(`${prefix}.rc`, 'utf8'));
  const stderr: string[] = fs.readFileSync(`${prefix}.stderr`, 'utf8').trim().split(/\r?\n/);
  const socketRecords = stderr.filter((line) => line.startsWith('SOCKET_OPTIONS,'));
  const [candidate] = socketRecords;
  const socketFormat =
    /^SOCKET_OPTIONS,send_sndhwm=\d+,send_rcvhwm=\d+,recv_sndhwm=\d+,recv_rcvhwm=\d+,batch=([1-9]\d*)$/;
  const match = socketRecords.length === 1 ? socketFormat.exec(candidate) : null;
  const socketOptions = match ? {
    text: candidate.slice('SOCKET_OPTIONS,'.length),
    batch: match[1]
  } : undefined;
  if (rc !== 0) {
    const detail = stderr.find((line) => line && !line.startsWith('SOCKET_OPTIONS,'));
    return {
      socketOptions,
      failure: rc === 124 || rc === 137 ? `timeout (rc=${rc})`
        : `rc=${rc}${detail ? ` ${detail}` : ''}`
    };
  }
  if (!socketOptions) {
    return { failure: 'missing or malformed SOCKET_OPTIONS' };
  }
  const lines: string[] = fs.readFileSync(`${prefix}.stdout`, 'utf8').trim().split(/\r?\n/);
  try {
    const resultPrefix = `RESULT,current,${pattern},${transport},${size},`;
    if (lines.length !== 5 || lines.some((line) => (
      !line.startsWith(resultPrefix) || !line.slice(line.lastIndexOf(',') + 1).trim()
    ))) {
      throw new Error('missing or malformed RESULT lines');
    }
    const metrics = primaryMetricsFromResultLines(pattern, size, lines) as PerfMetrics;
    if (!Object.values(metrics).every(Number.isFinite)) {
      throw new Error('non-finite RESULT metric');
    }
    return { socketOptions, metrics };
  } catch (error) {
    return { socketOptions, failure: String(error.message || error) };
  }
}

function singleOptions(plan: SinglePlan, batch = plan.caseEnv.PERF_SINGLE_BATCH || 'pattern- and size-dependent') {
  const { caseEnv } = plan;
  return [
    ['runs', plan.runs],
    ['patterns', plan.patterns.map(({ name }) => name).join(',') || 'none'],
    ['transports', plan.patterns[0]?.transports.map(({ name }) => name).join(',') || 'none'],
    ['msg_sizes', plan.sizes.join(',') || 'none'],
    ['pin_cpu', plan.pinCpu ? 'on' : 'off'],
    ['duration_seconds', caseEnv.PERF_SINGLE_DURATION_SECONDS],
    ['timeout_seconds', plan.timeout],
    ['fail_fast', Number(plan.failFast)],
    ['io_threads', caseEnv.PERF_IO_THREADS],
    ['batch', batch],
    ['part_count', process.env.PERF_PART_COUNT || '2'],
    ['hwm', caseEnv.PERF_SINGLE_HWM],
    ['sndhwm', caseEnv.PERF_SINGLE_SNDHWM],
    ['rcvhwm', caseEnv.PERF_SINGLE_RCVHWM],
    ['sndbuf', caseEnv.PERF_SINGLE_SNDBUF],
    ['rcvbuf', caseEnv.PERF_SINGLE_RCVBUF],
    ['sndtimeo_ms', integerEnv('PERF_SINGLE_SNDTIMEO_MS', 200)],
    ['rcvtimeo_ms', integerEnv('PERF_SINGLE_RCVTIMEO_MS', 200)]
  ];
}

function reportPreamble(plan: SinglePlan) {
  const meta = [
    ['commit', process.env.ZLINK_NODE_PERF_COMMIT],
    ['core_source', process.env.PERF_CORE_SOURCE],
    ['core_version', process.env.PERF_CORE_VERSION],
    ['core_runtime', process.env.PERF_CORE_RUNTIME],
    ['node_runtime', process.versions.node],
    ['runtime_libzlink', process.env.ZLINK_PERF_RUNTIME_LIBZLINK]
  ].map(([key, value]) => `META,${key},${value || 'unknown'}`);
  return [...meta, '', ...effectiveOptionLines('node', 'single', 'start', singleOptions(plan))];
}

function report(plan: SinglePlan, directory: string, preamblePrinted = false) {
  const out: string[] = reportPreamble(plan);
  if (!preamblePrinted) {
    out.forEach((line) => console.log(line));
  }
  const emit = (line = '') => {
    console.log(line);
    out.push(line);
  };
  const emitTable = (indent: string) => {
    emit(indent + singleTableHeaderLine());
    emit(indent + singleTableSeparatorLine());
  };

  const failures = [];
  const skips = [];
  const unsupported = [];
  const socketOptions = [];
  const batchSizes = new Set<string>();
  const success = [];
  let expected = 0;
  let failed = 0;

  for (const { name: pattern, transports } of plan.patterns) {
    emit('');
    emit(`## PATTERN: ${pattern} (${pattern.endsWith('_REQREP') ? 'request/reply' : 'one-way'})`);
    emit(`  > Benchmarking current for ${pattern}...`);
    for (const { name: transport, unavailable, runs } of transports) {
      emit(`    Testing ${transport}:`);
      if (unavailable) {
        emitTable('      ');
        for (const size of plan.sizes) {
          emit(`      ${singleTableRowLine(size, unavailable, null, pattern)}`);
        }
        if (unavailable === 'skip') {
          skips.push(`${pattern} current ${transport}: unavailable on Windows`);
        } else {
          unsupported.push(`UNSUPPORTED,current,${pattern},${transport}`);
        }
        emit(`    Testing ${transport}: Done`);
        continue;
      }

      expected += plan.sizes.length;
      const metricsBySize = plan.sizes.map(() => [] as PerfMetrics[]);
      const showRuns = plan.runs > 1;
      const indent = showRuns ? '        ' : '      ';
      for (const [run, ids] of runs.entries()) {
        if (showRuns) {
          emit(`      run ${run + 1}/${plan.runs}:`);
        }
        emitTable(indent);
        for (const [index, id] of ids.entries()) {
          const size = plan.sizes[index];
          const label = `${pattern} current ${transport} ${size}B run ${run + 1}`;
          const file = path.join(directory, `${id}.outcome`);
          const outcome = fs.existsSync(file)
            ? JSON.parse(fs.readFileSync(file, 'utf8'))
            : caseOutcome(directory, id, pattern, transport, size);
          if (outcome.socketOptions) {
            socketOptions.push(`${label}: ${outcome.socketOptions.text}`);
            batchSizes.add(outcome.socketOptions.batch);
          }
          const state: CaseStatus = outcome.metrics ? 'success' : 'fail';
          emit(indent + singleTableRowLine(size, state, outcome.metrics, pattern));
          if (outcome.metrics) {
            metricsBySize[index].push(outcome.metrics);
          } else {
            failures.push(`${label}: ${outcome.failure}`);
          }
        }
      }

      if (showRuns) {
        emit('      median:');
        emitTable(indent);
      }
      for (const [index, size] of plan.sizes.entries()) {
        const metrics = metricsBySize[index];
        const merged = metrics.length === plan.runs ? medianMetrics(metrics) : null;
        if (merged) {
          success.push({ pattern, transport, size, ...merged });
        } else {
          failed += 1;
        }
        if (showRuns) {
          emit(indent + singleTableRowLine(size, merged ? 'success' : 'fail', merged, pattern));
        }
      }
      emit(`    Testing ${transport}: Done`);
    }
  }

  const sections: [string, string[]][] = [
    ['Skips', skips], ['Failures', failures], ['Socket Options', socketOptions]
  ];
  for (const [header, lines] of sections) {
    if (lines.length || header === 'Socket Options') {
      emit('');
      emit(`## ${header}`);
      lines.forEach((line) => emit(`- ${line}`));
    }
  }

  emit('');
  const appliedBatches = [...batchSizes].join(',') || 'unavailable';
  effectiveOptionLines('node', 'single', 'result', singleOptions(plan, appliedBatches)).forEach(emit);
  if (success.length) {
    emit('');
    emit('## Result Data');
    resultDataLines(success).forEach(emit);
  }
  unsupported.forEach(emit);

  const status = success.length === expected ? 'complete' : 'partial';
  emit('');
  emit('## Completion');
  emit(`- success: ${success.length}`);
  emit(`- unsupported: ${unsupported.length * plan.sizes.length}`);
  emit(`- skip: ${skips.length * plan.sizes.length}`);
  emit(`- fail: ${failed}`);
  emit(`- status: ${status}`);
  emit(`- expected_result_lines: ${expected * 5}`);
  emit(`- actual_result_lines: ${success.length * 5}`);

  const reportDir = path.join(plan.resultsDir, 'single', 'report');
  fs.mkdirSync(reportDir, { recursive: true });
  const now = new Date();
  const pad = (value) => String(value).padStart(2, '0');
  const stamp = `${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}`
    + `_${pad(now.getHours())}${pad(now.getMinutes())}${pad(now.getSeconds())}`;
  const tag = plan.resultsTag ? `_${plan.resultsTag.trim().replace(/[^a-zA-Z0-9._-]+/g, '_')}` : '';
  const platform = { win32: 'windows', darwin: 'macos' }[process.platform] || 'linux';
  const resultFile = path.join(reportDir, `perf_node_single_${platform}_${stamp}${tag}.txt`);
  emit('');
  emit(`Saved result file: ${resultFile} (status=${status})`);
  const reportText = `${out.join('\n')}\n`;
  fs.writeFileSync(resultFile, reportText, 'utf8');
  retainLatestReports(reportDir, 'node', 'single');
  if (plan.output) {
    fs.writeFileSync(plan.output, reportText, 'utf8');
  }
  if (status !== 'complete') {
    process.exitCode = 1;
  }
}

function main() {
  const mode = process.env.ZLINK_NODE_SINGLE_MODE;
  const directory = process.env.ZLINK_NODE_SINGLE_DIR;
  if (mode === 'check') {
    const [id, pattern, transport, size] = process.argv.slice(2);
    const outcome = caseOutcome(directory, Number(id), pattern, transport, Number(size));
    fs.writeFileSync(path.join(directory, `${id}.outcome`), JSON.stringify(outcome));
    process.exitCode = outcome.metrics ? 0 : 1;
    return;
  }
  if (mode === 'report') {
    report(JSON.parse(fs.readFileSync(path.join(directory, 'plan.json'), 'utf8')), directory, true);
    return;
  }

  const options = parseCommonArgs(process.argv.slice(2), {
    pattern: 'ALL',
    duration: Number(process.env.PERF_SINGLE_DURATION_SECONDS || 5),
    msgSizes: defaultSingleMsgSizes(),
    resultsDir: path.join(process.cwd(), 'perf', 'results'),
    transports: defaultSingleTransports().filter(
      (transport) => process.platform !== 'win32' || process.env.PERF_TRANSPORTS || transport !== 'ipc'
    )
  });
  if (options.helpRequested) {
    usage();
    return;
  }

  const plan = makePlan(options);
  if (mode === 'plan') {
    writePlan(plan, directory);
    reportPreamble(plan).forEach((line) => console.log(line));
  } else if (plan.patterns.some(({ transports }) => transports.some(({ runs }) => runs.length))) {
    throw new Error('Run perf/single/run_benchmarks.sh to launch isolated benchmark cases.');
  } else {
    report(plan, '');
  }
}

try {
  main();
} catch (error) {
  console.error(error.message || error);
  process.exitCode = 1;
}
