/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.single;

import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.perf.PerfUtil;

final class PerfDealerRouter {
    private PerfDealerRouter() {
    }

    static PerfUtil.Result run(PerfUtil.Config config) {
        var batch = new PerfSingleBatch(config);
        try (var ctx = PerfUtil.newContext(config);
             RouterSocket receiver = ctx.createRouterSocket();
             DealerSocket sender = ctx.createDealerSocket();
             var received = new Received()) {
            sender.setRoutingId(PerfSingleBatch.SENDER);
            batch.connect(receiver, sender, receiver::bind, sender::connect);
            return batch.runOneWay(receiver, payload -> PerfSingleBatch.send(sender.send(), payload),
                flags -> receiver.recv(received, flags), received, PerfSingleBatch.SENDER);
        }
    }
}
