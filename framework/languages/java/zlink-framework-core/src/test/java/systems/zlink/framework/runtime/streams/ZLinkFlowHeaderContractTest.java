package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkFlowHeaderContractTest {
    @Test
    void executorWithoutFlowPassesTheOriginalWork() {
        AtomicReference<Runnable> submitted = new AtomicReference<>();
        Runnable work = () -> {};
        try (var ignored = ZLinkFlowContext.suppress()) {
            ZLinkFlowContext.propagating(submitted::set).execute(work);
        }
        assertSame(work, submitted.get());
    }

    @Test
    void executorPreservesCapturedFlowAndRestoresTheWorker() {
        AtomicReference<Runnable> submitted = new AtomicReference<>();
        AtomicReference<ZLinkFlowContext.State> observed = new AtomicReference<>();
        var captured = ZLinkFlowContext.create(ZLinkFlowOrigin.APPLICATION);
        try (var ignored = ZLinkFlowContext.enter(captured)) {
            ZLinkFlowContext.propagating(submitted::set)
                    .execute(() -> observed.set(ZLinkFlowContext.current()));
        }
        var worker = ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND);
        try (var ignored = ZLinkFlowContext.enter(worker)) {
            submitted.get().run();
            assertSame(worker, ZLinkFlowContext.current());
        }
        assertSame(captured, observed.get());
    }

    @Test
    void markerAndFlowPairRoundTrip() {
        ZLinkFlowContext.State flow = ZLinkFlowContext.create(ZLinkFlowOrigin.APPLICATION);
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        "Move",
                        Map.of(),
                        Optional.of("corr-1"),
                        Optional.of(flow.flowId()),
                        Optional.of(flow.origin()));

        byte[] encoded = ZLinkStreamHeaderCodec.encode(header);
        assertEquals(0xF2, Byte.toUnsignedInt(encoded[0]));
        assertEquals(header, ZLinkStreamHeaderCodec.decodeOrPlain(encoded));
        var withoutFlow =
                new ZLinkStreamHeader("Move", Map.of(), Optional.empty())
                        .withCorrelationId("corr-1");
        assertEquals(
                withoutFlow,
                ZLinkStreamHeaderCodec.decodeOrPlain(ZLinkStreamHeaderCodec.encode(withoutFlow)));
        assertTrue(
                flow.flowId()
                        .matches(
                                "[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"));
    }

    @Test
    void markerAndOptionalPairAreMandatory() {
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkStreamHeaderCodec.decodeOrPlain(new byte[] {1, 0, 0, 1, 'x'}));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.SEND,
                                ZLinkStreamCodec.JSON,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.empty(),
                                "Move",
                                Map.of(),
                                Optional.empty(),
                                Optional.of("018f2f1d-5d52-7b70-8f08-13fecf6f6abc"),
                                Optional.empty()));
    }

    @Test
    void scopeRestoresPreviousFlow() {
        ZLinkFlowContext.State outer = ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND);
        ZLinkFlowContext.State inner = ZLinkFlowContext.create(ZLinkFlowOrigin.TIMER);
        try (ZLinkFlowContext.Scope ignored = ZLinkFlowContext.enter(outer)) {
            try (ZLinkFlowContext.Scope nested = ZLinkFlowContext.enter(inner)) {
                assertEquals(inner, ZLinkFlowContext.current());
            }
            assertEquals(outer, ZLinkFlowContext.current());
        }
        assertEquals(null, ZLinkFlowContext.current());
    }

    @Test
    void suppressClearsAmbientFlowForOffProcessingPointsAndRestores() {
        //  Spec 27 §4: at Off a processing point neither keeps nor copies the
        //  ambient flow; the surrounding scope is restored afterwards.
        ZLinkFlowContext.State state = ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND);
        try (ZLinkFlowContext.Scope ignored = ZLinkFlowContext.enter(state)) {
            try (ZLinkFlowContext.Scope off = ZLinkFlowContext.suppress()) {
                assertEquals(null, ZLinkFlowContext.current());
            }
            assertEquals(state, ZLinkFlowContext.current());
        }
        try (ZLinkFlowContext.Scope noop = ZLinkFlowContext.suppress()) {
            assertEquals(null, ZLinkFlowContext.current());
        }
        assertEquals(null, ZLinkFlowContext.current());
    }

    @Test
    void enterOrCreateInstallsInboundPairOrStartsNewFlow() {
        ZLinkFlowContext.State inbound = ZLinkFlowContext.create(ZLinkFlowOrigin.APPLICATION);
        try (ZLinkFlowContext.Scope ignored =
                ZLinkFlowContext.enterOrCreate(inbound, ZLinkFlowOrigin.INBOUND)) {
            assertEquals(inbound, ZLinkFlowContext.current());
        }
        try (ZLinkFlowContext.Scope ignored =
                ZLinkFlowContext.enterOrCreate(null, ZLinkFlowOrigin.INBOUND)) {
            assertEquals(ZLinkFlowOrigin.INBOUND, ZLinkFlowContext.current().origin());
        }
        assertEquals(null, ZLinkFlowContext.current());
    }

    @Test
    void outboundEntryPreservesAmbientCreatesApplicationAndSuppressesAtOff() {
        try (ZLinkFlowContext.Scope ignored =
                ZLinkFlowContext.enterCurrentOrCreate(ZLinkFlowOrigin.APPLICATION, true)) {
            assertEquals(ZLinkFlowOrigin.APPLICATION, ZLinkFlowContext.current().origin());
            assertTrue(ZLinkFlowContext.isValidFlowId(ZLinkFlowContext.current().flowId()));
        }

        ZLinkFlowContext.State inbound = ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND);
        try (ZLinkFlowContext.Scope ignored = ZLinkFlowContext.enter(inbound)) {
            try (ZLinkFlowContext.Scope outbound =
                    ZLinkFlowContext.enterCurrentOrCreate(ZLinkFlowOrigin.APPLICATION, true)) {
                assertEquals(inbound, ZLinkFlowContext.current());
            }
            try (ZLinkFlowContext.Scope off =
                    ZLinkFlowContext.enterCurrentOrCreate(ZLinkFlowOrigin.APPLICATION, false)) {
                assertEquals(null, ZLinkFlowContext.current());
            }
            assertEquals(inbound, ZLinkFlowContext.current());
        }
    }

    @Test
    void flowIdValidationRequiresCanonicalUuidV7() {
        assertTrue(ZLinkFlowContext.isValidFlowId("018f2f1d-5d52-7b70-8f08-13fecf6f6abc"));
        assertEquals(false, ZLinkFlowContext.isValidFlowId("018f2f1d-5d52-6b70-8f08-13fecf6f6abc"));
        assertEquals(false, ZLinkFlowContext.isValidFlowId("018F2F1D-5D52-7B70-8F08-13FECF6F6ABC"));
        assertEquals(false, ZLinkFlowContext.isValidFlowId("not-a-flow-id"));
    }

    @Test
    void propagatedStageCompletesDependentsInsideCapturedFlowOnly() {
        ZLinkFlowContext.State first = ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND);
        CompletableFuture<String> source = new CompletableFuture<>();
        CompletionStage<String> propagated;
        try (ZLinkFlowContext.Scope ignored = ZLinkFlowContext.enter(first)) {
            propagated = ZLinkFlowContext.propagate(source);
        }
        var observed = propagated.thenApply(value -> ZLinkFlowContext.current());
        source.complete("ok");
        assertEquals(first, observed.toCompletableFuture().join());
        assertEquals(null, ZLinkFlowContext.current());

        CompletableFuture<String> noFlow = new CompletableFuture<>();
        var noFlowObserved =
                ZLinkFlowContext.propagate(noFlow).thenApply(value -> ZLinkFlowContext.current());
        noFlow.complete("ok");
        assertEquals(null, noFlowObserved.toCompletableFuture().join());

        CompletableFuture<String> failed = new CompletableFuture<>();
        try (ZLinkFlowContext.Scope ignored = ZLinkFlowContext.enter(first)) {
            var propagatedFailure = ZLinkFlowContext.propagate(failed);
            failed.completeExceptionally(new IllegalStateException("expected"));
            assertThrows(
                    CompletionException.class,
                    () -> propagatedFailure.toCompletableFuture().join());
        }
    }
}
