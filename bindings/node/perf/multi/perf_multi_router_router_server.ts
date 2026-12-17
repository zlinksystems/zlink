// SPDX-License-Identifier: MPL-2.0

'use strict';

const { parseMultiArgs } = require('./perf_multi_common');
const { runSocketReqRepServer } = require('./perf_multi_socket_reqrep');
const {
  resolveRoutedPattern,
  runRoutedSendSendServer
} = require('./perf_multi_routed_sendsend');

async function main() {
  const options = parseMultiArgs(process.argv.slice(2));
  const pattern = resolveRoutedPattern(
    process.env.PERF_MULTI_PATTERN,
    'ROUTER_ROUTER'
  );
  if (pattern.endsWith('_SENDSEND')) {
    await runRoutedSendSendServer({
      options,
      pattern,
      family: 'ROUTER_ROUTER'
    });
    return;
  }
  await runSocketReqRepServer(options, pattern, true);
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
