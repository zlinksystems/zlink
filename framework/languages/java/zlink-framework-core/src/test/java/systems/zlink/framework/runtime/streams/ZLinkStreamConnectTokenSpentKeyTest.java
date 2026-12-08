package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** The spent key covers only the authenticated nonce and sealed block (token[37..1085)). */
final class ZLinkStreamConnectTokenSpentKeyTest {
    private static final int SEALED_OFFSET = 61;

    @ParameterizedTest
    @ValueSource(ints = {21, 1085, 1164, 2047})
    void changedPublicByteIsSpentAfterSettlement(int offset) throws Throwable {
        var run = settledToken();
        byte[] changed = run.token.clone();
        changed[offset] ^= 0x01;
        assertEquals(
                List.of("spent"),
                verifyOnNewSession(run.verification, "public-" + offset, changed));
        assertEquals(List.of("spent"), verifyOnNewSession(run.verification, "same", run.token));
    }

    @Test
    void changedSealedByteIsInvalidNotSpent() throws Throwable {
        var run = settledToken();
        byte[] changed = run.token.clone();
        changed[SEALED_OFFSET] ^= 0x01;
        assertEquals(
                List.of("invalid_or_expired"),
                verifyOnNewSession(run.verification, "sealed", changed));
    }

    private record Settled(ZLinkStreamConnectTokenVerification verification, byte[] token) {}

    private static Settled settledToken() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var flow = flow();
        var verification = verification(current, null, Clock.systemUTC(), flow);
        var first = context(verification, "first", CompletableFuture.completedFuture(null), flow);
        var admission =
                new ZLinkStreamAuthenticationAdmission(
                        new ZLinkStreamAuthenticationAdmission.Settings("Login", 1, 500, null));
        first.trackAuthenticationRequest(LOGIN, admission.tryAdmit());
        var dispatch =
                dispatch(
                        first,
                        true,
                        () -> {
                            if (first.connectTokens().tryVerify(token, CLIENT).isEmpty()) {
                                return CompletableFuture.failedFuture(
                                        new IllegalStateException("expected token"));
                            }
                            return first.actors()
                                    .bindOrGet(ACTOR)
                                    .thenAccept(actor -> first.replyAccepted(LOGIN));
                        });
        dispatch.toCompletableFuture().get(5, TimeUnit.SECONDS);
        first.closeReplyRetries();
        assertTrue(first.connectTokens().tryVerify(token, CLIENT).isEmpty(), "outside dispatch");
        return new Settled(verification, token);
    }

    private static List<String> verifyOnNewSession(
            ZLinkStreamConnectTokenVerification verification, String peer, byte[] token)
            throws Exception {
        var context = context(verification, peer, CompletableFuture.completedFuture(null), flow());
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
                                context.connectTokens().tryVerify(token, CLIENT);
                                return CompletableFuture.completedFuture(null);
                            })
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }
        return results;
    }
}
