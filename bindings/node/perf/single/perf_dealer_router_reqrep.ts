// SPDX-License-Identifier: MPL-2.0

import { runCase } from './perf_single_common';
import { runSocketReqRep } from './perf_socket_reqrep';

if (require.main === module) {
  void runCase('DEALER_ROUTER_REQREP', (size, options) => runSocketReqRep(size, options, false));
}
