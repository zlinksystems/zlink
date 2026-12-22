// SPDX-License-Identifier: MPL-2.0
package systems.zlink.perf.comparison;

import static systems.zlink.perf.comparison.Comparison.JSON;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.perf.comparison.Comparison.EchoRequest;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

final class JavaRouterPeer {
    private static final Duration RECEIVE_FOREVER = Duration.ofMillis(-1);

    static void run(String mode, int size, String runId, String cell) throws Exception {
        try (var context = Comparison.createContext();
                var socket = context.createRouterSocket()) {
            socket.options().recvTimeout(RECEIVE_FOREVER);
            try (var envelope = new Received()) {
                socket.bind("tcp://127.0.0.1:*");
                var ready = Comparison.runtime();
                ready.put("endpoint", socket.options().lastEndpoint());
                Comparison.print(ready);
                var window = new Comparison.PeerWindow(size, runId);
                String payload = Comparison.payload(size);
                while (socket.recv(envelope, RecvFlags.NONE)) {
                    String received = mode.equals("request") ? Long.toString(System.nanoTime()) : null;
                    byte[] body = envelope.singlePartOrThrow().data();
                    var token = envelope.replyToken();
                    if (body.length > 0 && body[0] == '!') {
                        var rid = envelope.getRoutingId().orElseThrow();
                        var capability = token.orElseThrow();
                        window.control(
                                new String(body, StandardCharsets.UTF_8),
                                () -> {
                                    try (var ok = Message.from("OK")) {
                                        socket.reply(rid, capability).message(ok).submit();
                                    }
                                });
                    } else {
                        if (token.isPresent() != mode.equals("request"))
                            throw new IllegalStateException("unexpected workload operation kind");
                        var request = JSON.readValue(body, EchoRequest.class);
                        request.validate(window.runId, cell, window.phase, window.streams, payload);
                        window.validated();
                        if (token.isPresent()) {
                            try (var echo =
                                    Message.from(
                                            JSON.writeValueAsBytes(
                                                    request.reply(
                                                            received, "binding-java-monotonic")))) {
                                socket.reply(envelope.getRoutingId().orElseThrow(), token.get())
                                        .message(echo)
                                        .submit();
                            }
                        }
                    }
                    var result = window.settle(socket.options()::sendHwm, context);
                    if (result != null) {
                        Comparison.print(result);
                        return;
                    }
                }
                throw new IllegalStateException("target receive ended before stop");
            }
        }
    }

    private JavaRouterPeer() {}
}
