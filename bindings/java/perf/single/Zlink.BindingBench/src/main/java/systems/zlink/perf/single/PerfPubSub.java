/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.single;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.TopicMessage;
import systems.zlink.contracts.sockets.PubSocket;
import systems.zlink.contracts.sockets.SubSocket;
import systems.zlink.perf.PerfUtil;

final class PerfPubSub {
    private static final String TOPIC = "bench";
    private static final int DEFAULT_READY_SETTLE_MS = 1000;

    private PerfPubSub() {
    }

    static PerfUtil.Result run(PerfUtil.Config config) {
        var batch = new PerfSingleBatch(config);
        try (var ctx = PerfUtil.newContext(config);
             PubSocket publisher = ctx.createPubSocket();
             SubSocket subscriber = ctx.createSubSocket();
             var received = new TopicMessage()) {
            publisher.options().noDrop(!"0".equals(System.getenv("PERF_SINGLE_PUBSUB_XPUB_NODROP")));
            subscriber.setSubscription("");
            batch.connect(publisher, subscriber, publisher::bind, subscriber::connect, true);
            settleAfterReady();
            return batch.runOneWay(subscriber, payload -> {
                var publish = publisher.publish(TOPIC).message(payload);
                if (PerfUtil.measurementPartCount() == 1) {
                    publish.submit();
                } else {
                    try (Message tail = PerfUtil.measurementTail()) {
                        publish.message(tail).submit();
                    }
                }
            }, flags -> {
                if (!subscriber.subscribe(received, flags)) {
                    return false;
                }
                if (received.getRoutingId().isPresent() || !TOPIC.equals(received.topic())) {
                    throw new IllegalStateException("invalid single PUBSUB metadata");
                }
                return true;
            }, received::parts, received::close);
        }
    }

    private static void settleAfterReady() {
        int millis = PerfUtil.intEnv("PERF_SINGLE_PUBSUB_READY_SETTLE_MS", DEFAULT_READY_SETTLE_MS);
        if (millis > 0) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("pubsub settle interrupted", ex);
            }
        }
    }
}
