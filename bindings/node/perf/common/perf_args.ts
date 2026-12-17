// SPDX-License-Identifier: MPL-2.0

'use strict';

const MIN_MSG_SIZE = 29;
// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.
const SINGLE_WARMUP_MS = 1_000;
// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2.
const SINGLE_SOCKET_TIMEOUT_MS = 200;
const STANDARD_MSG_SIZES = [64, 256, 1024, 4096, 16384, 65536];
const STREAM_MSG_SIZES = [64, 256, 1024, 4096, 16384, 65536];
const MULTI_MSG_SIZES = [64, 256, 1024, 4096, 16384, 65536];
const DEFAULT_SINGLE_TRANSPORTS = ['tcp', 'tls', 'ws', 'wss', 'inproc', 'ipc'];
const DEFAULT_MULTI_TRANSPORTS = ['tcp', 'tls', 'ws', 'wss'];
const MULTI_PATTERN_NAMES = [
  'DEALER_DEALER',
  'DEALER_ROUTER_SENDSEND',
  'DEALER_ROUTER_REQREP',
  'ROUTER_ROUTER_SENDSEND',
  'ROUTER_ROUTER_REQREP',
  'PUBSUB',
  'STREAM'
];
const MULTI_PATTERN_NAME_SET = new Set(MULTI_PATTERN_NAMES);

function integerEnv(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') {
    return fallback;
  }
  const parsed = Number(raw);
  return Number.isFinite(parsed) ? Math.trunc(parsed) : fallback;
}

function singleDurationSeconds(value: number) {
  if (!Number.isInteger(value) || value < 1 || value > 0x7fff_ffff) {
    throw new Error('--duration must be a positive integer in seconds');
  }
  return value;
}

function singleSocketTimeoutMs(name: string, fallback = SINGLE_SOCKET_TIMEOUT_MS): number {
  const raw = process.env[name];
  const timeout = raw === undefined || raw === '' ? fallback : Number(raw);
  if (!Number.isInteger(timeout) || timeout < 1 || timeout > 0x7fff_ffff) {
    throw new Error(`${name} must be an integer from 1 to 2147483647`);
  }
  return timeout;
}

function resolveMultiConnectReadyTimeoutMs(explicit) {
  return Number.isFinite(explicit)
    ? explicit
    : integerEnv('PERF_MULTI_CONNECT_READY_TIMEOUT_MS',
      integerEnv('PERF_CONNECT_READY_TIMEOUT_MS', 10000));
}

function parseSizeList(value, fallback) {
  if (!value) {
    return fallback;
  }
  return value.split(',').map((part) => {
    const size = Number(part.trim());
    if (!Number.isFinite(size) || size < MIN_MSG_SIZE) {
      throw new Error(`invalid msg size: ${part}`);
    }
    return size;
  });
}

function parseStringList(value, fallback) {
  if (!value) {
    return fallback;
  }
  return value.split(',').map((part) => part.trim()).filter(Boolean);
}

function parseCommonArgs(argv, defaults) {
  const multi = defaults.clients !== undefined;
  const options = {
    pattern: defaults.pattern,
    duration: defaults.duration,
    latencyDuration: undefined,
    msgSizes: defaults.msgSizes,
    resultsDir: defaults.resultsDir,
    resultsTag: '',
    output: '',
    runs: 1,
    transports: defaults.transports || [],
    clients: defaults.clients,
    pinCpu: false,
    ioThreads: undefined,
    hwm: undefined,
    sendHwm: undefined,
    recvHwm: undefined,
    sndbuf: undefined,
    rcvbuf: undefined,
    autoHwmProfile: undefined,
    serverIoThreads: undefined,
    clientIoThreads: undefined,
    sendTimeoutMs: undefined,
    recvTimeoutMs: undefined,
    connectConcurrency: undefined,
    transportTransitionMs: undefined,
    patternTransitionMs: undefined,
    serverReadyTimeoutMs: undefined,
    connectReadyTimeoutMs: undefined,
    monitorHwm: undefined,
    serverShutdownTimeoutMs: undefined,
    serverBindPort: undefined,
    msgSizesExplicit: false,
    transportsExplicit: false,
    clientsExplicit: false,
    helpRequested: false,
    ...(!multi ? { batch: undefined, buffer: undefined } : {})
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--build-dir' || arg.startsWith('--build-dir=')) {
      throw new Error(
        '--build-dir is not supported by the Node perf runner because its '
        + 'TypeScript and native artifacts use fixed package paths '
        + '(dist, dist-tools, build/Release, and prebuilds/<platform>-<arch>)'
      );
    }
    if (!multi && arg.startsWith('--') && !['--reuse-build', '--clean-build', '--help', '--pin-cpu'].includes(arg)
        && (argv[i + 1] === undefined || argv[i + 1].startsWith('--'))) {
      throw new Error(`${arg} requires a value`);
    }
    if (arg === '--pattern') {
      options.pattern = argv[i + 1];
      i += 1;
    } else if (arg === '--duration') {
      options.duration = Number(argv[i + 1]);
      i += 1;
    } else if (multi && (arg === '--latency-duration' || arg === '--monitor-hwm-bytes')) {
      const value = argv[++i];
      if (value === undefined || value.startsWith('--')) {
        throw new Error(`${arg} requires a value`);
      }
      if (arg === '--latency-duration') {
        options.latencyDuration = value;
      } else {
        options.monitorHwm = value;
      }
    } else if (multi && arg.startsWith('--latency-duration=')) {
      options.latencyDuration = arg.slice('--latency-duration='.length);
    } else if (multi && arg === '--msg-size') {
      options.msgSizes = parseSizeList(argv[i + 1], defaults.msgSizes).slice(0, 1);
      options.msgSizesExplicit = true;
      i += 1;
    } else if (arg === '--msg-sizes') {
      options.msgSizes = parseSizeList(argv[i + 1], defaults.msgSizes);
      options.msgSizesExplicit = true;
      i += 1;
    } else if (arg === '--results-dir') {
      options.resultsDir = argv[i + 1];
      i += 1;
    } else if (arg === '--results-tag') {
      options.resultsTag = argv[i + 1];
      i += 1;
    } else if (arg === '--output') {
      options.output = argv[i + 1];
      i += 1;
    } else if (arg === '--runs') {
      options.runs = Number(argv[i + 1]);
      i += 1;
    } else if (arg === '--transports') {
      options.transports = parseStringList(argv[i + 1], defaults.transports || []);
      options.transportsExplicit = true;
      i += 1;
    } else if (arg === '--pin-cpu') {
      options.pinCpu = true;
    } else if (arg === '--io-threads') {
      options.ioThreads = Number(argv[i + 1]);
      i += 1;
    } else if (!multi && arg === '--batch') {
      options.batch = Number(argv[i + 1]);
      i += 1;
    } else if (arg === '--hwm') {
      options.hwm = Number(argv[i + 1]);
      i += 1;
    } else if (arg === '--send-hwm') {
      options.sendHwm = Number(argv[i + 1]);
      i += 1;
    } else if (arg === '--recv-hwm') {
      options.recvHwm = Number(argv[i + 1]);
      i += 1;
    } else if (arg === '--buf') {
      if (multi) {
        options.sndbuf = argv[i + 1];
        options.rcvbuf = argv[i + 1];
      } else {
        options.buffer = argv[i + 1];
      }
      i += 1;
    } else if (arg === '--sndbuf') {
      options.sndbuf = argv[i + 1];
      i += 1;
    } else if (arg === '--rcvbuf') {
      options.rcvbuf = argv[i + 1];
      i += 1;
    } else if (multi && arg === '--server-io-threads') {
      options.serverIoThreads = Number(argv[i + 1]);
      i += 1;
    } else if (multi && arg === '--client-io-threads') {
      options.clientIoThreads = Number(argv[i + 1]);
      i += 1;
    } else if (multi && (arg === '--sndtimeo' || arg === '--send-timeout-ms')) {
      options.sendTimeoutMs = Number(argv[i + 1]);
      i += 1;
    } else if (multi && (arg === '--rcvtimeo' || arg === '--recv-timeout-ms')) {
      options.recvTimeoutMs = Number(argv[i + 1]);
      i += 1;
    } else if (multi && arg === '--connect-concurrency') {
      options.connectConcurrency = Number(argv[i + 1]);
      i += 1;
    } else if (multi && arg === '--transport-transition-ms') {
      options.transportTransitionMs = Number(argv[i + 1]);
      i += 1;
    } else if (multi && arg === '--pattern-transition-ms') {
      options.patternTransitionMs = Number(argv[i + 1]);
      i += 1;
    } else if (multi && arg === '--server-ready-timeout-ms') {
      options.serverReadyTimeoutMs = Number(argv[i + 1]);
      i += 1;
    } else if (multi && arg === '--connect-ready-timeout-ms') {
      options.connectReadyTimeoutMs = Number(argv[i + 1]);
      i += 1;
    } else if (multi && arg === '--server-shutdown-timeout-ms') {
      options.serverShutdownTimeoutMs = Number(argv[i + 1]);
      i += 1;
    } else if (multi && arg === '--server-bind-port') {
      options.serverBindPort = Number(argv[i + 1]);
      i += 1;
    } else if (multi && arg === '--auto-hwm-profile') {
      options.autoHwmProfile = argv[i + 1];
      i += 1;
    } else if (arg === '--clients') {
      if (typeof defaults.clients === 'undefined') {
        throw new Error('--clients is not supported for this runner');
      }
      options.clients = Number(argv[i + 1]);
      options.clientsExplicit = true;
      i += 1;
    } else if (arg === '--reuse-build' || arg === '--clean-build') {
      // The official shell runner owns these modes and forwards the flags so
      // the TypeScript argument contract remains common across bindings.
    } else if (arg === '--help' || arg === '-h') {
      options.helpRequested = true;
    } else {
      throw new Error(`unsupported argument: ${arg}`);
    }
  }

  return options;
}

function resolveSinglePatternNames(pattern) {
  const normalized = String(pattern || 'ALL').trim().toUpperCase();
  return normalized === 'ALL'
    ? ['PAIR', 'PUBSUB', 'DEALER_DEALER', 'DEALER_ROUTER', 'DEALER_ROUTER_REQREP', 'ROUTER_ROUTER', 'ROUTER_ROUTER_REQREP']
    : normalized.split(',').map((value) => value.trim().toUpperCase()).filter(Boolean);
}

function normalizeMultiPatternName(pattern) {
  const upper = pattern.trim().toUpperCase();
  if (upper === 'DEALER_ROUTER') {
    return 'DEALER_ROUTER_SENDSEND';
  }
  if (upper === 'ROUTER_ROUTER') {
    return 'ROUTER_ROUTER_SENDSEND';
  }
  return upper;
}

function resolveMultiPatternNames(pattern) {
  const normalized = String(pattern || 'ALL').trim().toUpperCase();
  const patterns = normalized === 'ALL'
    ? MULTI_PATTERN_NAMES.slice()
    : normalized.split(',').map(normalizeMultiPatternName).filter(Boolean);
  for (const patternName of patterns) {
    if (!MULTI_PATTERN_NAME_SET.has(patternName)) {
      throw new Error(`unsupported multi pattern: ${patternName}`);
    }
  }
  return patterns;
}

function parseSingleBatch(value) {
  if (value === undefined || value === '') {
    return undefined;
  }
  const batch = Number(value);
  if (!Number.isSafeInteger(batch) || batch < 1) {
    throw new Error('--batch / PERF_SINGLE_BATCH must be a positive integer');
  }
  return batch;
}

function defaultSingleMsgSizes() {
  return parseSizeList(process.env.PERF_MSG_SIZES, STANDARD_MSG_SIZES.slice());
}

function defaultMultiMsgSizes(patternNames, explicitMsgSizes) {
  if (explicitMsgSizes) {
    return null;
  }
  const envSizes = process.env.PERF_MSG_SIZES;
  const envStreamSizes = process.env.PERF_MULTI_STREAM_MSG_SIZES || process.env.PERF_STREAM_MSG_SIZES;
  const onlyStream = patternNames.length > 0
    && patternNames.every((name) => name === 'STREAM');
  if (onlyStream && envStreamSizes) {
    return parseSizeList(envStreamSizes, STREAM_MSG_SIZES.slice());
  }
  if (envSizes) {
    return parseSizeList(envSizes, MULTI_MSG_SIZES.slice());
  }
  if (onlyStream) {
    return STREAM_MSG_SIZES.slice();
  }
  return MULTI_MSG_SIZES.slice();
}

function defaultSingleTransports() {
  const defaults = DEFAULT_SINGLE_TRANSPORTS.filter(
    (transport) => process.platform !== 'win32' || transport !== 'ipc'
  );
  return parseStringList(process.env.PERF_TRANSPORTS, defaults);
}

function defaultMultiTransports() {
  return parseStringList(process.env.PERF_TRANSPORTS, DEFAULT_MULTI_TRANSPORTS.slice());
}

module.exports = {
  DEFAULT_MULTI_TRANSPORTS,
  DEFAULT_SINGLE_TRANSPORTS,
  MIN_MSG_SIZE,
  MULTI_MSG_SIZES,
  MULTI_PATTERN_NAMES,
  SINGLE_WARMUP_MS,
  STANDARD_MSG_SIZES,
  STREAM_MSG_SIZES,
  defaultMultiMsgSizes,
  defaultSingleMsgSizes,
  defaultMultiTransports,
  defaultSingleTransports,
  integerEnv,
  parseCommonArgs,
  parseSingleBatch,
  resolveMultiConnectReadyTimeoutMs,
  resolveMultiPatternNames,
  resolveSinglePatternNames,
  singleDurationSeconds,
  singleSocketTimeoutMs
};
