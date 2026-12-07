package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;

import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * STREAM nodes of one server instance share a consumption record when they verify the same Spot
 * address with the same current key and protocol ID (02-udp-transport.md:87,115); a different
 * current key keeps its own record.
 */
final class ZLinkStreamConnectTokenSharedRecordTest {
    @Test
    void nodeWithTheSameSpotKeyAndProtocolSeesTheTokenSpent() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var tls = node(current, null, List.of());
        // The previous key does not separate records; only the current key does.
        var wss = node(current, key((byte) 2), List.of(tls));

        assertEquals(List.of("accepted"), authenticate(tls, "tls", token));
        assertEquals(List.of("spent"), authenticate(wss, "wss", token));
    }

    @Test
    void nodeWithAnotherCurrentKeyKeepsItsOwnRecord() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var first = node(current, null, List.of());
        var rotated = node(key((byte) 2), current, List.of(first));

        assertEquals(List.of("accepted"), authenticate(first, "first", token));
        assertEquals(List.of("accepted"), authenticate(rotated, "rotated", token));
    }

    private static ZLinkStreamConnectTokenVerification node(
            byte[] current, byte[] previous, List<ZLinkStreamConnectTokenVerification> started) {
        return new ZLinkStreamConnectTokenVerification(
                options(current, previous, SPOT),
                "test-stream",
                Clock.systemUTC(),
                flow(),
                started);
    }

    /** Verifies and binds on a new session, then reports the validation results it recorded. */
    private static List<String> authenticate(
            ZLinkStreamConnectTokenVerification verification, String peer, byte[] token)
            throws Exception {
        var flow = flow();
        var context = context(verification, peer, CompletableFuture.completedFuture(null), flow);
        var admission =
                new ZLinkStreamAuthenticationAdmission(
                        new ZLinkStreamAuthenticationAdmission.Settings("Login", 1, 500, null));
        context.trackAuthenticationRequest(LOGIN, admission.tryAdmit());
        List<String> results = new ArrayList<>();
        try (var metrics =
                ZLinkRuntimeMetrics.install(
                        new ZLinkRuntimeMetrics.Sink() {
                            @Override
                            public void increment(String name, Map<String, String> tags) {
                                if (name.equals("zlink.stream.connect_token.validations")) {
                                    results.add(tags.get("result"));
                                }
                            }
                        })) {
            dispatch(
                            context,
                            true,
                            () -> {
                                if (context.connectTokens().tryVerify(token, CLIENT).isEmpty()) {
                                    return CompletableFuture.completedFuture(null);
                                }
                                return context.actors()
                                        .bindOrGet(ACTOR)
                                        .thenAccept(actor -> context.replyAccepted(LOGIN));
                            })
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        } finally {
            context.closeReplyRetries();
        }
        return results;
    }
}
