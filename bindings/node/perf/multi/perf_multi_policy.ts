// SPDX-License-Identifier: MPL-2.0

'use strict';

const DEALER_ROUTER_SENDSEND_RUNNER = {
  server: 'perf_multi_dealer_router_server.js',
  client: 'perf_multi_dealer_router_client.js'
};

const DEALER_ROUTER_REQREP_RUNNER = {
  server: 'perf_multi_dealer_router_server.js',
  client: 'perf_multi_dealer_router_client.js'
};

const ROUTER_ROUTER_SENDSEND_RUNNER = {
  server: 'perf_multi_router_router_server.js',
  client: 'perf_multi_router_router_client.js'
};

const ROUTER_ROUTER_REQREP_RUNNER = {
  server: 'perf_multi_router_router_server.js',
  client: 'perf_multi_router_router_client.js'
};

const MULTI_PATTERN_RUNNERS = {
  DEALER_DEALER: {
    server: 'perf_multi_dealer_dealer_server.js',
    client: 'perf_multi_dealer_dealer_client.js'
  },
  DEALER_ROUTER: DEALER_ROUTER_SENDSEND_RUNNER,
  DEALER_ROUTER_SENDSEND: DEALER_ROUTER_SENDSEND_RUNNER,
  DEALER_ROUTER_REQREP: DEALER_ROUTER_REQREP_RUNNER,
  ROUTER_ROUTER: ROUTER_ROUTER_SENDSEND_RUNNER,
  ROUTER_ROUTER_SENDSEND: ROUTER_ROUTER_SENDSEND_RUNNER,
  ROUTER_ROUTER_REQREP: ROUTER_ROUTER_REQREP_RUNNER,
  PUBSUB: {
    server: 'perf_multi_pubsub_server.js',
    client: 'perf_multi_pubsub_client.js'
  },
  STREAM: {
    server: 'perf_multi_stream_server.js',
    client: null
  }
};

const POLICY_TRANSPORTS = {
  DEALER_DEALER: ['tcp', 'tls', 'ws', 'wss'],
  DEALER_ROUTER: ['tcp', 'tls', 'ws', 'wss'],
  DEALER_ROUTER_SENDSEND: ['tcp', 'tls', 'ws', 'wss'],
  DEALER_ROUTER_REQREP: ['tcp', 'tls', 'ws', 'wss'],
  ROUTER_ROUTER: ['tcp', 'tls', 'ws', 'wss', 'ipc'],
  ROUTER_ROUTER_SENDSEND: ['tcp', 'tls', 'ws', 'wss', 'ipc'],
  ROUTER_ROUTER_REQREP: ['tcp', 'tls', 'ws', 'wss', 'ipc'],
  PUBSUB: ['tcp', 'tls', 'ws', 'wss'],
  STREAM: ['tcp', 'tls', 'ws', 'wss']
};

function patternMsgSizes(patternName, requestedSizes) {
  const allowed = patternName === 'STREAM'
    ? [64, 256, 1024, 65536]
    : [64, 256, 1024, 4096, 16384, 65536];
  return requestedSizes.filter((size) => allowed.includes(size));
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

function defaultClientsForPattern(patternName) {
  if (patternName === 'STREAM') {
    return positiveIntegerEnv('PERF_MULTI_DEFAULT_STREAM_CLIENTS', 'PERF_STREAM_DEFAULT_CLIENTS') ?? 100;
  }
  return positiveIntegerEnv('PERF_MULTI_DEFAULT_CLIENTS', 'PERF_DEFAULT_CLIENTS') ?? 100;
}

module.exports = {
  MULTI_PATTERN_RUNNERS,
  POLICY_TRANSPORTS,
  patternMsgSizes,
  positiveIntegerEnv,
  defaultClientsForPattern
};
