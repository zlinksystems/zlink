/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.single;

import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.perf.PerfUtil;

final class PerfRouterRouter {
    private PerfRouterRouter() {
    }

    static PerfUtil.Result run(PerfUtil.Config config) {
        var batch = new PerfSingleBatch(config);
        try (var ctx = PerfUtil.newContext(config);
             RouterSocket receiver = ctx.createRouterSocket();
             RouterSocket sender = ctx.createRouterSocket();
             var received = new Received()) {
            receiver.setRoutingId(PerfSingleBatch.RECEIVER);
            sender.setRoutingId(PerfSingleBatch.SENDER);
            sender.options().mandatory(true);
            sender.options().setConnectRoutingId(PerfSingleBatch.RECEIVER);
            batch.connect(receiver, sender, receiver::bind, sender::connect);
            return batch.runOneWay(receiver,
                payload -> PerfSingleBatch.send(sender.send(PerfSingleBatch.RECEIVER), payload),
                flags -> receiver.recv(received, flags), received, PerfSingleBatch.SENDER);
        }
    }
}
