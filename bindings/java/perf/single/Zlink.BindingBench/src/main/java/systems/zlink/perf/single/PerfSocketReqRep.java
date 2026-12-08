/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.single;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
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
                router.options().setConnectRoutingId(SERVER_RID);
                request = () -> router.request(SERVER_RID);
                connect = router::connect;
            } else {
                DealerSocket dealer = (DealerSocket) client;
                dealer.setRoutingId(DEALER_RID);
                request = dealer::request;
                connect = dealer::connect;
            }
            batch.connect(server, client, server::bind, connect);
            server.options().recvTimeout(PerfSingleBatch.WAIT_FOREVER);

            // The requester owns completion progress before the first submit.
            // poll() settles reply stages inline on this same thread.
            try (var completionPoller = Zlink.createPoller()) {
                completionPoller.add(client, 0, PollEventFlags.POLLCOMPLETION);
                var completionEvents = new PollEvents(1);
                var replies = new ArrayDeque<CompletableFuture<List<Message>>>(batch.size());
                PerfSingleBatch.Receive receive = flags -> server.recv(received, flags);
                try {
                    return batch.run(current -> {
                        for (int i = 0; i < current.size(); i++) {
                            replies.add(submitRequest(request, current, multipart));
                        }
                        for (int i = 0; i < current.size(); i++) {
                            current.receiveBatchMessage(server, receive, i == 0);
                            try {
                                reply(received);
                            } finally {
                                received.close();
                            }
                        }
                        finish(completionPoller, completionEvents, current, replies);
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
                               ArrayDeque<CompletableFuture<List<Message>>> replies) {
        while (!replies.isEmpty()) {
            Duration timeout = batch.receiveWaitTimeout();
            boolean expired = timeout.isZero();
            int ready = poller.wait(events,
                timeout == PerfSingleBatch.WAIT_FOREVER ? timeout : Duration.ZERO);
            if (ready == 0 && timeout != PerfSingleBatch.WAIT_FOREVER && !expired) {
                timeout = batch.receiveWaitTimeout();
                if (!timeout.isZero()) {
                    ready = poller.wait(events, timeout);
                }
            }
            int pending = replies.size();
            // A poll can settle several replies inline. Timestamp them at the
            // first point where their completion is observable by the runner.
            long receivedAt = PerfUtil.nowNs();
            // The single replier sends replies in request order on one connection.
            // Consume each settled head and leave the pending suffix for the next poll.
            while (!replies.isEmpty()) {
                List<Message> parts;
                try {
                    parts = replies.getFirst().getNow(null);
                } catch (CompletionException failure) {
                    throw new IllegalStateException("single request completion failed",
                        failure.getCause());
                }
                if (parts == null) {
                    break;
                }
                replies.removeFirst();
                try {
                    batch.record(parts, receivedAt);
                } finally {
                    Message.closeAll(parts);
                }
            }
            if (replies.size() == pending && (ready == 0 || expired)) {
                throw new IllegalStateException("batch reply completion timed out");
            }
        }
    }

    private static void releaseReplies(ArrayDeque<CompletableFuture<List<Message>>> replies) {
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
