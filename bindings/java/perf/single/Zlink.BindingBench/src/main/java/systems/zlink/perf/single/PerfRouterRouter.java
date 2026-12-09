/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.single;

import systems.zlink.contracts.core.RoutingId;
import java.nio.charset.StandardCharsets;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.perf.PerfUtil;

final class PerfRouterRouter {
    static final RoutingId ROUTER1 = RoutingId.from("ROUTER1".getBytes(StandardCharsets.UTF_8));
    static final RoutingId ROUTER2 = RoutingId.from("ROUTER2".getBytes(StandardCharsets.UTF_8));

    private PerfRouterRouter() {
    }

    static PerfUtil.Result run(PerfUtil.Config config) {
        var batch = new PerfSingleBatch(config);
        try (var ctx = PerfUtil.newContext(config);
             RouterSocket receiver = ctx.createRouterSocket();
             RouterSocket sender = ctx.createRouterSocket();
             var received = new Received()) {
            receiver.setRoutingId(ROUTER1);
            sender.setRoutingId(ROUTER2);
            receiver.options().mandatory(true);
            sender.options().mandatory(true);
            sender.options().setConnectRoutingId(ROUTER1);
            batch.connect(receiver, sender, receiver::bind, sender::connect);
            return batch.runOneWay(receiver, payload -> PerfSingleBatch.send(sender.send(ROUTER1), payload),
                flags -> receiver.recv(received, flags), received::parts, received::close);
        }
    }
}
