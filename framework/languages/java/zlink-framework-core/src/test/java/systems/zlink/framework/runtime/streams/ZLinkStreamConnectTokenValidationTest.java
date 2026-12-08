package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.streams.ZLinkConnectTokenClaims;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

final class ZLinkStreamConnectTokenValidationTest {
    @Test
    void recordsAcceptedAndAllFourFailureReasons() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] previous = key((byte) 2);
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        byte[] wrongKey = issue(key((byte) 3), CLIENT, SPOT, now);
        byte[] wrongClient = issue(current, CLIENT + 1, SPOT, now);
        byte[] wrongServer = issue(current, CLIENT, "127.0.0.1:40002", now);
        byte[] valid = issue(previous, CLIENT, SPOT, now);
        var flow = flow();
        var clock = new ValidationClock(now);
        var verification = verification(current, previous, clock, flow);
        var context = context(verification, "first", CompletableFuture.completedFuture(null), flow);

        List<String> results = new ArrayList<>();
        List<Optional<ZLinkConnectTokenClaims>> claims = new ArrayList<>();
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
            assertTrue(context.connectTokens().tryVerify(valid, CLIENT).isEmpty());
            dispatch(
                            context,
                            false,
                            () -> {
                                claims.add(context.connectTokens().tryVerify(valid, CLIENT));
                                return CompletableFuture.completedFuture(null);
                            })
                    .toCompletableFuture()
                    .join();
            dispatch(
                            context,
                            true,
                            () -> {
                                for (byte[] token :
                                        List.of(wrongKey, wrongClient, wrongServer, valid, valid)) {
                                    claims.add(context.connectTokens().tryVerify(token, CLIENT));
                                }
                                return CompletableFuture.completedFuture(null);
                            })
                    .toCompletableFuture()
                    .join();

            clock.now = now.plusSeconds(90);
            var expiredContext =
                    context(verification, "expired", CompletableFuture.completedFuture(null), flow);
            dispatch(
                            expiredContext,
                            true,
                            () -> {
                                claims.add(expiredContext.connectTokens().tryVerify(valid, CLIENT));
                                return CompletableFuture.completedFuture(null);
                            })
                    .toCompletableFuture()
                    .join();
        }

        assertEquals(
                List.of(
                        "invalid_or_expired",
                        "wrong_client",
                        "wrong_server",
                        "accepted",
                        "spent",
                        "invalid_or_expired"),
                results);
        assertEquals(
                List.of(false, false, false, false, true, false, false),
                claims.stream().map(Optional::isPresent).toList());
        var accepted = claims.get(4).orElseThrow();
        assertEquals(CLIENT, accepted.clientId());
        assertEquals(SPOT, accepted.spotAddress());
        assertEquals(now, accepted.issuedAt());
        assertArrayEquals(new byte[] {7, 8}, accepted.applicationData());
        assertTrue(context.connectTokens().tryVerify(valid, CLIENT).isEmpty());
    }

    private static final class ValidationClock extends Clock {
        private Instant now;

        ValidationClock(Instant now) {
            this.now = now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return Clock.fixed(now, zone);
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
