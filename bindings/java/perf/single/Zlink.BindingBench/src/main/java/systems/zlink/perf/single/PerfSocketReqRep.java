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
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.RequestOperation;
import systems.zlink.contracts.messaging.RequestSubmitOperation;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfSocketPollSet;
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
        Duration requestTimeout = Duration.ofMillis(config.recvTimeoutMs());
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

            // The requester owns completion progress before the first submit.
            // poll() settles reply stages inline on this same thread.
            try (PerfSocketPollSet poller = PerfSocketPollSet.fromSockets(
                     List.of(client), PollEventFlags.POLLCOMPLETION)) {
                PerfSingleBatch.Receive receive = flags -> server.recv(received, flags);
                var replies = new ArrayList<CompletableFuture<CompletedReply>>(batch.size());
                return batch.run(current -> {
                    try {
                        for (int i = 0; i < current.size(); i++) {
                            replies.add(submitRequest(request, current, multipart,
                                requestTimeout));
                        }
                        for (int i = 0; i < current.size(); i++) {
                            PerfSingleBatch.receive(receive, i == 0);
                            try {
                                reply(received);
                            } finally {
                                received.close();
                            }
                        }
                        finish(poller, current, replies);
                    } finally {
                        releaseReplies(replies);
                    }
                });
            }
        }
    }

    private static CompletableFuture<CompletedReply> submitRequest(
        Supplier<RequestOperation> request, PerfSingleBatch batch, boolean multipart,
        Duration timeout) {
        try (Message payload = batch.payload();
             Message tail = multipart ? PerfUtil.measurementTail() : null) {
            RequestSubmitOperation operation = request.get().message(payload);
            if (tail != null) {
                operation.message(tail);
            }
            var submission = operation.timeout(timeout).submit();
            if (submission.result() != SubmitResult.OK) {
                throw new ZlinkSubmitException(submission.result());
            }
            // The public stage has no timestamp. Capture it as the poller
            // completes each reply so the batch can apply the deadline later.
            return submission.reply().thenApply(CompletedReply::new).toCompletableFuture();
        }
    }

    private static void reply(Received received) {
        // Echo the wire parts so the requester validates exactly what arrived.
        List<Message> parts = received.parts();
        if (parts.isEmpty()) {
            // A reply requires a part. An empty payload settles this request
            // and is excluded by the measurement validator.
            try (Message empty = new Message(0)) {
                received.reply().message(empty).submit();
            }
            return;
        }
        var reply = received.reply().message(parts.getFirst());
        for (int i = 1; i < parts.size(); i++) {
            reply.message(parts.get(i));
        }
        reply.submit();
    }

    private static void finish(PerfSocketPollSet poller, PerfSingleBatch batch,
                               List<CompletableFuture<CompletedReply>> replies) {
        for (var reply : replies) {
            while (!reply.isDone()) {
                poller.poll(-1);
            }
        }
        for (var reply : replies) {
            CompletedReply completed;
            try {
                completed = reply.join();
            } catch (CompletionException failure) {
                throw new IllegalStateException("single request completion failed",
                    failure.getCause());
            }
            batch.record(completed.parts(), completed.receivedAt());
        }
    }

    private static void releaseReplies(List<CompletableFuture<CompletedReply>> replies) {
        for (var reply : replies) {
            Future.State state = reply.state();
            if (state == Future.State.SUCCESS) {
                reply.resultNow().close();
            } else if (state == Future.State.RUNNING) {
                // A failed send/recv can leave previously submitted requests pending.
                reply.thenAccept(CompletedReply::close);
            }
        }
        replies.clear();
    }

    private record CompletedReply(List<Message> parts, long receivedAt) {
        CompletedReply(List<Message> parts) {
            this(parts, PerfUtil.nowNs());
        }

        void close() {
            Message.closeAll(parts);
        }
    }
}
