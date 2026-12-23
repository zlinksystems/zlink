package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.streams.ZLinkSessionActor;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

final class ZLinkStreamConnectTokenSettlementTest {
    private enum Terminal {
        NO_BIND,
        EXCEPTION,
        CANCELLED,
        BIND_FAILURE,
        DISCONNECTED
    }

    @Test
    void bindAndHandlerSuccessCommitOnlyAfterHandlerCompletion() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var flow = flow();
        var verification = verification(current, null, Clock.systemUTC(), flow);
        var first = context(verification, "first", CompletableFuture.completedFuture(null), flow);
        var rejected =
                assertThrows(
                        CompletionException.class,
                        () -> first.actors().bind(ACTOR).toCompletableFuture().join());
        assertEquals("Authentication failed.", rejected.getCause().getMessage());

        var admission =
                new ZLinkStreamAuthenticationAdmission(
                        new ZLinkStreamAuthenticationAdmission.Settings("Login", 1, 500, null));
        var lease = admission.tryAdmit();
        first.trackAuthenticationRequest(LOGIN, lease);
        var handler = new CompletableFuture<Void>();
        var bound = new CompletableFuture<Void>();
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
                                    .whenComplete(
                                            (actor, error) -> {
                                                if (error != null)
                                                    bound.completeExceptionally(error);
                                            })
                                    .thenCompose(
                                            actor -> {
                                                first.replyAccepted(LOGIN);
                                                bound.complete(null);
                                                return handler;
                                            });
                        });
        bound.get(5, TimeUnit.SECONDS);
        assertTrue(lease.isTerminal());
        assertFalse(dispatch.toCompletableFuture().isDone());
        assertFalse(verifyOnAnotherSession(verification, "pending", token));

        handler.complete(null);
        dispatch.toCompletableFuture().get(5, TimeUnit.SECONDS);
        first.closeReplyRetries();
        assertFalse(verifyOnAnotherSession(verification, "spent", token));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void unreliableMessagesAreDroppedUntilTheTokenBindsAnActor(boolean verify) throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var flow = flow();
        var sent = new ArrayList<Integer>();
        var context =
                context(
                        verify ? verification(current, null, Clock.systemUTC(), flow) : null,
                        "peer",
                        CompletableFuture.completedFuture(null),
                        flow,
                        sent);
        var received = new ArrayList<String>();
        try (var metrics = ZLinkRuntimeMetricProbe.install()) {
            await(receiveUnreliable(context, recording(received, "early")));
            await(context.client().send("state").unreliable(1).submit());
            await(dispatch(context, false, recording(received, "reliable")));
            assertEquals(verify ? List.of("reliable") : List.of("early", "reliable"), received);
            assertEquals(verify ? List.of() : List.of(1), sent);
            assertEquals(verify ? 2 : 0, metrics.count("zlink.stream.unreliable.dropped"));

            await(
                    dispatch(
                            context,
                            true,
                            () -> {
                                assertEquals(
                                        verify,
                                        context.connectTokens()
                                                .tryVerify(token, CLIENT)
                                                .isPresent());
                                return context.actors()
                                        .bind(ACTOR)
                                        .thenCompose(
                                                actor ->
                                                        context.client()
                                                                .send("state")
                                                                .unreliable(2)
                                                                .submit());
                            }));
            received.clear();
            await(receiveUnreliable(context, recording(received, "late")));
            await(context.client().send("state").unreliable(3).submit());
            assertEquals(List.of("late"), received);
            assertEquals(verify ? List.of(2, 3) : List.of(1, 2, 3), sent);
            assertEquals(verify ? 2 : 0, metrics.count("zlink.stream.unreliable.dropped"));
        }
    }

    private static Supplier<CompletionStage<Void>> recording(List<String> received, String name) {
        return () -> {
            received.add(name);
            return CompletableFuture.completedFuture(null);
        };
    }

    private static void await(CompletionStage<Void> stage) throws Exception {
        stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @Test
    void concurrentSessionsReserveTheSameTokenOnce() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var flow = flow();
        var verification = verification(current, null, Clock.systemUTC(), flow);
        var first = context(verification, "first", CompletableFuture.completedFuture(null), flow);
        var second = context(verification, "second", CompletableFuture.completedFuture(null), flow);
        var firstVerified = new CompletableFuture<Boolean>();
        var secondVerified = new CompletableFuture<Boolean>();
        var finish = new CompletableFuture<Void>();

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var firstDispatch =
                    executor.submit(() -> reserveWhileActive(first, token, firstVerified, finish));
            var secondDispatch =
                    executor.submit(
                            () -> reserveWhileActive(second, token, secondVerified, finish));
            try {
                boolean firstWon = firstVerified.get(5, TimeUnit.SECONDS);
                boolean secondWon = secondVerified.get(5, TimeUnit.SECONDS);
                assertTrue(firstWon ^ secondWon);
            } finally {
                finish.complete(null);
            }
            firstDispatch.get(5, TimeUnit.SECONDS).toCompletableFuture().get(5, TimeUnit.SECONDS);
            secondDispatch.get(5, TimeUnit.SECONDS).toCompletableFuture().get(5, TimeUnit.SECONDS);
        }

        assertTrue(verifyOnAnotherSession(verification, "after-release", token));
    }

    private static CompletionStage<Void> reserveWhileActive(
            ZLinkStreamSessionContextState context,
            byte[] token,
            CompletableFuture<Boolean> verified,
            CompletableFuture<Void> finish) {
        return dispatch(
                context,
                true,
                () -> {
                    verified.complete(context.connectTokens().tryVerify(token, CLIENT).isPresent());
                    return finish;
                });
    }

    @ParameterizedTest
    @EnumSource(Terminal.class)
    void releasesReservationWhenAuthenticationDoesNotComplete(Terminal terminal) throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var flow = flow();
        var verification = verification(current, null, Clock.systemUTC(), flow);
        var bind = new CompletableFuture<Void>();
        var sent = new ArrayList<Integer>();
        var first = context(verification, "first", bind, flow, sent);
        var admission =
                new ZLinkStreamAuthenticationAdmission(
                        new ZLinkStreamAuthenticationAdmission.Settings("Login", 1, 500, null));
        var lease = admission.tryAdmit();
        first.trackAuthenticationRequest(LOGIN, lease);
        var handler = new CompletableFuture<Void>();
        var reserved = new AtomicBoolean();
        var bound = new CompletableFuture<Void>();
        var dispatch =
                dispatch(
                        first,
                        true,
                        () -> {
                            reserved.set(
                                    first.connectTokens().tryVerify(token, CLIENT).isPresent());
                            return switch (terminal) {
                                case NO_BIND -> CompletableFuture.completedFuture(null);
                                case EXCEPTION, CANCELLED, DISCONNECTED ->
                                        first.actors()
                                                .bind(ACTOR)
                                                .whenComplete(
                                                        (actor, error) -> {
                                                            if (error != null)
                                                                bound.completeExceptionally(error);
                                                        })
                                                .thenCompose(
                                                        actor -> {
                                                            first.replyAccepted(LOGIN);
                                                            bound.complete(null);
                                                            return handler;
                                                        });
                                case BIND_FAILURE ->
                                        first.actors().bind(ACTOR).thenAccept(actor -> {});
                            };
                        });
        assertTrue(reserved.get());
        if (terminal == Terminal.BIND_FAILURE) {
            bind.completeExceptionally(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.REJECTED, "Actor bind failed."));
        } else {
            bind.complete(null);
        }
        if (terminal != Terminal.NO_BIND && terminal != Terminal.BIND_FAILURE) {
            bound.get(5, TimeUnit.SECONDS);
            assertTrue(lease.isTerminal());
        }
        switch (terminal) {
            case EXCEPTION ->
                    handler.completeExceptionally(new IllegalStateException("handler failed"));
            case CANCELLED -> handler.cancel(false);
            case DISCONNECTED -> {
                var reservation = first.closeReplyRetries();
                assertTrue(first.connectTokens().tryVerify(token, CLIENT).isEmpty());
                // The connection's cleanup undoes the bind before it frees the token.
                assertFalse(verifyOnAnotherSession(verification, "before-cleanup", token));
                first.releaseToken(reservation);
                assertTrue(verifyOnAnotherSession(verification, "during-close", token));
                handler.complete(null);
            }
            default -> {}
        }
        dispatch.toCompletableFuture().get(5, TimeUnit.SECONDS);
        await(first.client().send("state").unreliable(1).submit());
        assertEquals(List.of(), sent);
        assertTrue(verifyOnAnotherSession(verification, "retry", token));
        if (terminal == Terminal.DISCONNECTED) return;

        assertEquals(List.of(), first.actors().bound());
        if (terminal == Terminal.BIND_FAILURE) return;
        await(
                dispatch(
                        first,
                        true,
                        () -> {
                            assertTrue(first.connectTokens().tryVerify(token, CLIENT).isPresent());
                            return first.actors().bind(ACTOR).thenAccept(actor -> {});
                        }));
        assertEquals(1, first.actors().bound().size());
        assertFalse(verifyOnAnotherSession(verification, "consumed", token));
    }

    @Test
    void failedBindDoesNotRejectTheAuthenticationThatBoundAnotherActor() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var flow = flow();
        var verification = verification(current, null, Clock.systemUTC(), flow);
        var refuse = new AtomicBoolean(true);
        var context =
                context(
                        verification,
                        "peer",
                        flow,
                        new Wire(
                                () ->
                                        refuse.get()
                                                ? CompletableFuture.failedFuture(
                                                        new ZLinkFrameworkException(
                                                                ZLinkFrameworkErrorKind.REJECTED,
                                                                "Actor bind failed."))
                                                : CompletableFuture.completedFuture(null),
                                CompletableFuture.completedFuture(null),
                                new ArrayList<>(),
                                new ArrayList<>()));
        var kept = new ActorRef("kept", 1, "mesh", RoutingId.from("node"));
        await(
                dispatch(
                        context,
                        true,
                        () -> {
                            assertTrue(
                                    context.connectTokens().tryVerify(token, CLIENT).isPresent());
                            return context.actors()
                                    .bind(ACTOR)
                                    .handle((actor, error) -> error)
                                    .thenCompose(
                                            error -> {
                                                assertNotNull(error);
                                                refuse.set(false);
                                                return context.actors().bind(kept);
                                            })
                                    .thenAccept(actor -> {});
                        }));
        assertEquals(
                List.of("kept"),
                context.actors().bound().stream().map(ZLinkSessionActor::actorId).toList());
        assertFalse(verifyOnAnotherSession(verification, "spent", token));
    }

    // The relay to an Actor on another node ends normally when the Actor answers with an error.
    @Test
    void relayedErrorReplyDoesNotRejectTheAuthentication() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var flow = flow();
        var verification = verification(current, null, Clock.systemUTC(), flow);
        var wire = wire(CompletableFuture.completedFuture(null));
        var context = context(verification, "peer", flow, wire);
        await(
                dispatch(
                        context,
                        true,
                        request -> {
                            assertTrue(
                                    context.connectTokens().tryVerify(token, CLIENT).isPresent());
                            return context.actors()
                                    .bind(ACTOR)
                                    .thenCompose(
                                            actor -> actor.relay(request, ZLinkMessage.empty()));
                        }));
        assertEquals(List.of(ZLinkStreamMessageKind.ERROR), wire.replies());
        assertEquals(1, context.actors().bound().size());
        assertFalse(verifyOnAnotherSession(verification, "spent", token));
    }

    // The binding is published before the finished bind is recorded.
    @Test
    void unreliableActorPushBeforeTheBindIsRecordedIsDropped() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var flow = flow();
        var announced = new CompletableFuture<Void>();
        var wire = wire(announced);
        var context =
                context(verification(current, null, Clock.systemUTC(), flow), "peer", flow, wire);
        var actors = (ZLinkSessionActorsRuntime) context.actors();
        try (var metrics = ZLinkRuntimeMetricProbe.install()) {
            var dispatch =
                    dispatch(
                            context,
                            true,
                            () -> {
                                assertTrue(
                                        context.connectTokens()
                                                .tryVerify(token, CLIENT)
                                                .isPresent());
                                return context.actors().bind(ACTOR).thenAccept(actor -> {});
                            });
            assertFalse(dispatch.toCompletableFuture().isDone());
            push(actors, 4);
            assertEquals(List.of(), wire.unreliableChannels());
            assertEquals(1, metrics.count("zlink.stream.unreliable.dropped"));

            announced.complete(null);
            await(dispatch);
            push(actors, 5);
            assertEquals(List.of(5), wire.unreliableChannels());
            assertEquals(1, metrics.count("zlink.stream.unreliable.dropped"));
        }
    }

    private static Wire wire(CompletionStage<Void> announced) {
        return new Wire(
                () -> CompletableFuture.completedFuture(null),
                announced,
                new ArrayList<>(),
                new ArrayList<>());
    }

    /** Delivers the unreliable push of the Actor's node to the session's node. */
    private static void push(ZLinkSessionActorsRuntime actors, int channel) throws Exception {
        var actor =
                new ZLinkBackendActorRef(
                        ACTOR.nodeRid(), ACTOR.actorId(), ACTOR.objectGeneration());
        var command =
                new ZLinkServiceM6BWireCodec.BoundSessionSend(
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, 1, 1, 1), 1, channel);
        try (var part = Message.from("push")) {
            assertTrue(
                    actors.acceptBoundSessionSendAsync(
                                    command,
                                    ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(
                                            List.of(part)))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void bindFinishedAfterItsAuthenticationFailedIsUndone() throws Throwable {
        byte[] current = key((byte) 1);
        byte[] token = issue(current, CLIENT, SPOT, Instant.now());
        var flow = flow();
        var nativeBind = new CompletableFuture<Void>();
        var context =
                context(
                        verification(current, null, Clock.systemUTC(), flow),
                        "peer",
                        nativeBind,
                        flow);
        var late = new CompletableFuture<ZLinkSessionActor>();
        await(
                dispatch(
                        context,
                        true,
                        () -> {
                            assertTrue(
                                    context.connectTokens().tryVerify(token, CLIENT).isPresent());
                            context.actors()
                                    .bind(ACTOR)
                                    .whenComplete(
                                            (actor, error) -> {
                                                if (error == null) late.complete(actor);
                                                else late.completeExceptionally(error);
                                            });
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException("handler failed"));
                        }));
        nativeBind.complete(null);
        var failure = assertThrows(ExecutionException.class, () -> late.get(5, TimeUnit.SECONDS));
        assertTrue(failure.getCause().getMessage().contains("Authentication failed."));
        assertEquals(List.of(), context.actors().bound());
    }

    private static boolean verifyOnAnotherSession(
            ZLinkStreamConnectTokenVerification verification, String peer, byte[] token)
            throws Exception {
        var context = context(verification, peer, CompletableFuture.completedFuture(null), flow());
        var verified = new AtomicBoolean();
        dispatch(
                        context,
                        true,
                        () -> {
                            verified.set(
                                    context.connectTokens().tryVerify(token, CLIENT).isPresent());
                            return CompletableFuture.completedFuture(null);
                        })
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        return verified.get();
    }
}
