/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.single;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.function.Supplier;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.RequestOperation;
import systems.zlink.contracts.messaging.RequestSubmitOperation;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfUtil;

final class PerfSocketReqRep {
    private static final RoutingId SERVER_RID = RoutingId.from(
        "SERVER".getBytes(StandardCharsets.UTF_8));
    private static final RoutingId CLIENT_RID = RoutingId.from(
        "CLIENT".getBytes(StandardCharsets.UTF_8));
    private static final RoutingId DEALER_RID = RoutingId.from(
        "DEALER-REQ".getBytes(StandardCharsets.UTF_8));

    // The public REQREP option requires a finite timeout. Give the runner's
    // case timeout precedence over the Core request timer.
    private static final Duration MAX_REQUEST_TIMEOUT = Duration.ofMillis(Integer.MAX_VALUE);

    private PerfSocketReqRep() {
    }

    static PerfUtil.Result run(PerfUtil.Config config, boolean routedClient) {
        PerfSingleBatch batch = new PerfSingleBatch(config);
        boolean multipart = PerfUtil.measurementPartCount() == 2;
        try (Context ctx = PerfUtil.newContext(config);
             RouterSocket server = ctx.createRouterSocket();
             Socket client = routedClient ? ctx.createRouterSocket()
                                          : ctx.createDealerSocket();
             Received received = new Received()) {
            Supplier<RequestOperation> request;
            Consumer<String> connect;
            if (client instanceof RouterSocket router) {
                server.setRoutingId(SERVER_RID);
                server.options().mandatory(true);
                router.setRoutingId(CLIENT_RID);
                router.options().mandatory(true);
                router.options().requestTimeout(MAX_REQUEST_TIMEOUT);
                router.options().setConnectRoutingId(SERVER_RID);
                request = () -> router.request(SERVER_RID);
                connect = router::connect;
            } else {
                DealerSocket dealer = (DealerSocket) client;
                dealer.setRoutingId(DEALER_RID);
                dealer.options().requestTimeout(MAX_REQUEST_TIMEOUT);
                request = dealer::request;
                connect = dealer::connect;
            }
            batch.connect(server, client, server::bind, connect);

            // The requester owns completion progress before the first submit.
            // poll() settles reply stages inline on this same thread.
            try (var poller = Zlink.createPoller()) {
                poller.add(client, 0, PollEventFlags.POLLCOMPLETION);
                var events = new PollEvents(1);
                var replies = new ArrayList<CompletableFuture<List<Message>>>(batch.size());
                try {
                    return batch.run(current -> {
                        for (int i = 0; i < current.size(); i++) {
                            replies.add(submitRequest(request, current, multipart));
                        }
                        for (int i = 0; i < current.size(); i++) {
                            if (!server.recv(received, RecvFlags.NONE)) {
                                throw new IllegalStateException("batch request receive failed");
                            }
                            try {
                                reply(received);
                            } finally {
                                received.close();
                            }
                        }
                        finish(poller, events, current, replies);
                    });
                } catch (RuntimeException | Error failure) {
                    releaseReplies(replies);
                    throw failure;
                }
            }
        }
    }

    private static CompletableFuture<List<Message>> submitRequest(
        Supplier<RequestOperation> request, PerfSingleBatch batch, boolean multipart) {
        try (Message payload = batch.payload();
             Message tail = multipart ? PerfUtil.measurementTail() : null) {
            RequestSubmitOperation operation = request.get().message(payload);
            if (tail != null) {
                operation.message(tail);
            }
            var submission = operation.submit();
            if (submission.result() != SubmitResult.OK) {
                throw new ZlinkSubmitException(submission.result());
            }
            return submission.reply().toCompletableFuture();
        }
    }

    private static void reply(Received received) {
        // Echo the wire parts so the requester validates exactly what arrived.
        List<Message> parts = received.parts();
        var reply = received.reply().message(parts.getFirst());
        for (int i = 1; i < parts.size(); i++) {
            reply.message(parts.get(i));
        }
        reply.submit();
    }

    private static void finish(Poller poller, PollEvents events, PerfSingleBatch batch,
                               ArrayList<CompletableFuture<List<Message>>> replies) {
        while (!replies.isEmpty()) {
            poller.wait(events, PerfSingleBatch.WAIT_FOREVER);
            // A poll can settle several replies inline. Timestamp them at the
            // first point where their completion is observable by the runner.
            long receivedAt = PerfUtil.nowNs();
            for (int index = 0; index < replies.size();) {
                List<Message> parts;
                try {
                    parts = replies.get(index).getNow(null);
                } catch (CompletionException failure) {
                    throw new IllegalStateException("single request completion failed",
                        failure.getCause());
                }
                if (parts == null) {
                    index++;
                    continue;
                }
                // Remove the settled stage without shifting pending entries.
                var last = replies.removeLast();
                if (index < replies.size()) {
                    replies.set(index, last);
                }
                try {
                    batch.record(parts, receivedAt);
                } finally {
                    Message.closeAll(parts);
                }
            }
        }
    }

    private static void releaseReplies(List<CompletableFuture<List<Message>>> replies) {
        for (var reply : replies) {
            Future.State state = reply.state();
            if (state == Future.State.SUCCESS) {
                Message.closeAll(reply.resultNow());
            } else if (state == Future.State.RUNNING) {
                // A failed send/recv can leave previously submitted requests pending.
                reply.thenAccept(Message::closeAll);
            }
        }
        replies.clear();
    }
}
