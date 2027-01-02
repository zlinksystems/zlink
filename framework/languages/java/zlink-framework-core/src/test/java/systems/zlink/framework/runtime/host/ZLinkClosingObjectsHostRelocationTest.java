package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess;
import systems.zlink.framework.spots.SpotRef;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRelocationAdapter;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.testing.ZLinkReplaceableStore;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Host relocation rules for objects whose {@code Closing} CAS races the source seal (spec
 * 05-host-relocation-flow §5.1, §12, §17).
 */
final class ZLinkClosingObjectsHostRelocationTest {
    private static final String MESH = "closing-objects";
    private static final RoutingId SOURCE = RoutingId.from("closing-source");
    private static final RoutingId TARGET = RoutingId.from("closing-target");
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final Map<String, Gate> GATES = new ConcurrentHashMap<>();
    private static final Map<String, ZLinkInstanceSpotContext> INSTANCE_CONTEXTS =
            new ConcurrentHashMap<>();

    enum Kind {
        ACTOR,
        SPOT_WIDE_SPOT,
        INSTANCE_SPOT
    }

    @AfterEach
    void cleanupGates() {
        GATES.values().forEach(gate -> gate.release.complete(null));
        GATES.clear();
        INSTANCE_CONTEXTS.clear();
    }

    /** Host reaches {@code Relocated/None} while post-CAS Actor destroy cleanup is still held. */
    @Test
    void actorDestroyDoesNotBlockRelocatedAfterClosingCasCommits() throws Exception {
        try (var hosts = new Hosts(true)) {
            String actor = hosts.createOnSource(Kind.ACTOR, "closing-actor");
            String keeper = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "keeper");
            ActorRef ref = await(hosts.source.actorManager().find(actor)).orElseThrow();
            var deleteGate = new Gate();
            hosts.sourceStore.holdDelete(
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(actor)),
                    deleteGate);

            assertTrue(await(hosts.source.actorManager().destroy(ref)));
            await(deleteGate.entered);

            var result = await(hosts.relocate(WAIT));
            assertEquals(
                    ZLinkFrameworkRelocationOutcome.RELOCATED, result.outcome(), result::toString);
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, keeper));
            assertEquals(SOURCE, hosts.owner(Kind.ACTOR, actor));

            deleteGate.release.complete(null);
            awaitCondition(() -> hosts.owner(Kind.ACTOR, actor) == null);
        }
    }

    /** A failed {@code Closing} CAS keeps the object {@code Ready} and moves it to the target. */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void failedClosingCasKeepsObjectReadyAndMovesIt(Kind kind) throws Exception {
        try (var hosts = new Hosts(true)) {
            String id = hosts.createOnSource(kind, "cas-fail");
            var writeFailure = new IllegalStateException("closing cas rejected");
            hosts.sourceStore.failNextPut(storeKey(kind, id), writeFailure);

            CompletionStage<Boolean> removal = hosts.beginRemove(kind, id);
            assertThrows(ExecutionException.class, () -> await(removal));
            assertEquals(SOURCE, hosts.owner(kind, id));

            assertRelocated(hosts.relocate(WAIT));
            assertEquals(TARGET, hosts.owner(kind, id));
        }
    }

    /**
     * When the {@code Closing} CAS response is unavailable after committing {@code CLOSING}, the
     * Actor is excluded from relocation and stays closed on the source.
     */
    @Test
    void actorClosingCasWithCommittedStoreStateExcludesActorFromRelocation() throws Exception {
        try (var hosts = new Hosts(true)) {
            String actor = hosts.createOnSource(Kind.ACTOR, "committed-after-error");
            String keeper = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "keeper");
            var deleteGate = new Gate();
            hosts.sourceStore.holdDelete(
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(actor)),
                    deleteGate);
            hosts.sourceStore.failNextPutAfterCommit(
                    storeKey(Kind.ACTOR, actor), new IllegalStateException("response unavailable"));

            assertTrue(await(hosts.beginRemove(Kind.ACTOR, actor)));
            await(deleteGate.entered);

            assertRelocated(hosts.relocate(WAIT));
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, keeper));
            assertEquals(SOURCE, hosts.owner(Kind.ACTOR, actor));

            deleteGate.release.complete(null);
            awaitCondition(() -> hosts.owner(Kind.ACTOR, actor) == null);
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "INSTANCE_SPOT"})
    void spotDiscardedWhileReadingAuthorityCannotBeSkipped(Kind kind) throws Exception {
        try (var hosts = new Hosts(true)) {
            String id = hosts.createOnSource(kind, "discard-authority");
            var gate = new Gate();
            hosts.sourceStore.holdNextReadBefore(storeKey(kind, id), gate);
            var relocation = hosts.relocate(WAIT);
            try {
                await(gate.entered);
                await(
                        ZLinkLocationRuntimeTestAccess.discardExecution(
                                ZLinkFrameworkRuntimeTestAccess.locationRuntime(hosts.source),
                                authorityKey(kind, id)));
            } finally {
                gate.release.complete(null);
            }
            var result = await(relocation);
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, hosts.source.state());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "INSTANCE_SPOT"})
    void discardedSpotInLaterBatchFailsAfterShellCommit(Kind kind) throws Exception {
        try (var hosts = new Hosts(true)) {
            String shell = hosts.createPerActorOnSource("shell");
            String id = hosts.createOnSource(kind, "discard-before-batch");
            var gate = new Gate();
            hosts.sharedStore.holdNextPut(storeKey(Kind.SPOT_WIDE_SPOT, shell), gate);
            var relocation = hosts.relocate(WAIT);
            try {
                await(gate.entered);
                await(
                        ZLinkLocationRuntimeTestAccess.discardExecution(
                                ZLinkFrameworkRuntimeTestAccess.locationRuntime(hosts.source),
                                authorityKey(kind, id)));
            } finally {
                gate.release.complete(null);
            }

            var result = await(relocation);
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, shell));
            assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
            assertEquals(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, result.reason());
            assertEquals(ZLinkFrameworkRuntimeState.ERROR, hosts.source.state());
        }
    }

    /**
     * Objects in later batches whose destroy or {@code Close} returns {@code true} while an earlier
     * batch runs are not created on the target, and moving the remaining units gives {@code
     * Relocated/None}.
     */
    @Test
    void objectsClosedWhileEarlierBatchRunsAreNotMoved() throws Exception {
        try (var hosts = new Hosts(true)) {
            String shell = hosts.createPerActorOnSource("batch1-shell");
            String actor = hosts.createOnSource(Kind.ACTOR, "batch2-actor");
            String wideSpot = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "batch3-wide");
            String instanceSpot = hosts.createOnSource(Kind.INSTANCE_SPOT, "batch3-instance");
            String keeper = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "batch3-keeper");

            var shellWrite = new Gate();
            hosts.sharedStore.holdNextPut(storeKey(Kind.SPOT_WIDE_SPOT, shell), shellWrite);
            var relocation = hosts.relocate(WAIT);
            await(shellWrite.entered);

            assertTrue(await(hosts.beginRemove(Kind.ACTOR, actor)));
            assertTrue(await(hosts.beginRemove(Kind.SPOT_WIDE_SPOT, wideSpot)));
            assertTrue(await(hosts.beginRemove(Kind.INSTANCE_SPOT, instanceSpot)));

            shellWrite.release.complete(null);
            assertRelocated(relocation);

            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, shell));
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, keeper));
            awaitCondition(() -> hosts.owner(Kind.ACTOR, actor) == null);
            awaitCondition(() -> hosts.owner(Kind.SPOT_WIDE_SPOT, wideSpot) == null);
            awaitCondition(() -> hosts.owner(Kind.INSTANCE_SPOT, instanceSpot) == null);
        }
    }

    /** Closing the last object while waiting for a target finishes {@code Relocated/None}. */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void closingLastObjectDuringTargetWaitEndsRelocatedWithoutDeadline(Kind kind) throws Exception {
        try (var hosts = new Hosts(false)) {
            String only = hosts.createOnSource(kind, "last");
            var closingGate = kind == Kind.ACTOR ? null : gate("closing:" + only);
            var relocation = hosts.relocate(Duration.ofSeconds(30)).toCompletableFuture();
            assertFalse(relocation.isDone());

            CompletionStage<Boolean> removal = hosts.beginRemove(kind, only);
            if (closingGate != null) {
                await(closingGate.entered);
            } else {
                assertTrue(await(removal));
            }
            var result = relocation.get(5, TimeUnit.SECONDS);
            assertEquals(
                    ZLinkFrameworkRelocationOutcome.RELOCATED, result.outcome(), result::toString);
            assertEquals(ZLinkFrameworkRelocationReason.NONE, result.reason(), result::toString);
            if (closingGate != null) {
                closingGate.release.complete(null);
                assertTrue(await(removal));
            }
            awaitCondition(() -> hosts.owner(kind, only) == null);
        }
    }

    /**
     * An in-flight {@code Closing} CAS settles before relocation captures the object; when the CAS
     * commits the object is excluded without failing host relocation.
     */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void inFlightClosingCasSettlesBeforeRelocationCapturesObject(Kind kind) throws Exception {
        try (var hosts = new Hosts(true)) {
            String closingId = hosts.createOnSource(kind, "in-flight-closing");
            String keeper = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "keeper");
            var casGate = new Gate();
            hosts.sourceStore.holdNextPut(storeKey(kind, closingId), casGate);

            var removal = hosts.beginRemove(kind, closingId).toCompletableFuture();
            await(casGate.entered);

            var captureGate = gate("capture:" + closingId);
            var relocation = hosts.relocate(WAIT).toCompletableFuture();
            assertFalse(captureGate.entered.isDone());
            assertFalse(relocation.isDone());

            casGate.release.complete(null);
            assertTrue(await(removal));
            assertRelocated(relocation);
            assertFalse(captureGate.entered.isDone());
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, keeper));
            awaitCondition(() -> hosts.owner(kind, closingId) == null);
        }
    }

    /**
     * While {@code Capture} runs on a state-preserving object, owner-node destroy and {@code Close}
     * end with {@code UNAVAILABLE} and the object moves to the target.
     */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void captureRefusesDestroyAndCloseWithUnavailableAndMovesObject(Kind kind) throws Exception {
        try (var hosts = new Hosts(true)) {
            String id = hosts.createOnSource(kind, "captured");
            var captureGate = gate("capture:" + id);
            var relocation = hosts.relocate(WAIT);
            await(captureGate.entered);

            var call = hosts.beginRemove(kind, id).toCompletableFuture();
            var failure = assertThrows(ExecutionException.class, () -> await(call));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());

            captureGate.release.complete(null);
            assertRelocated(relocation);
            assertEquals(TARGET, hosts.owner(kind, id));
        }
    }

    /**
     * When both the {@code Closing} CAS response and follow-up read fail after the CAS actually
     * committed, the object finishes cleanup once Store recovers and heartbeat runs.
     */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void uncertainClosingThatCommittedFinishesCleanupAfterStoreRecovers(Kind kind)
            throws Exception {
        try (var hosts = new Hosts(true)) {
            String id = hosts.createOnSource(kind, "uncertain-committed");
            ZLinkStoreKey key = storeKey(kind, id);
            var outage = new IllegalStateException("store unavailable");
            hosts.sourceStore.failNextPutAndReads(key, outage, true);

            var first =
                    assertThrows(
                            ExecutionException.class, () -> await(hosts.beginRemove(kind, id)));
            assertTrue(
                    ZLinkRelocationClosingRace.isUncertainCommit(first.getCause()),
                    () -> "unexpected failure: " + first.getCause());
            assertEquals(SOURCE, hosts.owner(kind, id));
            if (kind == Kind.ACTOR) {
                assertThrows(ExecutionException.class, () -> await(hosts.requestObject(kind, id)));
            }

            hosts.sourceStore.clearReadFailure(key);
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            awaitCondition(() -> hosts.owner(kind, id) == null);
        }
    }

    /**
     * When both the {@code Closing} CAS response and follow-up read fail and the CAS did not
     * commit, the object reopens after Store recovers and heartbeat runs, accepts messages again,
     * and can be closed again.
     */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void uncertainClosingThatDidNotCommitReopensAndAcceptsMessagesAfterStoreRecovers(Kind kind)
            throws Exception {
        try (var hosts = new Hosts(true)) {
            String id = hosts.createOnSource(kind, "uncertain-uncommitted");
            ZLinkStoreKey key = storeKey(kind, id);
            var outage = new IllegalStateException("store unavailable");
            hosts.sourceStore.failNextPutAndReads(key, outage, false);

            var first =
                    assertThrows(
                            ExecutionException.class, () -> await(hosts.beginRemove(kind, id)));
            assertTrue(
                    ZLinkRelocationClosingRace.isUncertainCommit(first.getCause()),
                    () -> "unexpected failure: " + first.getCause());
            assertEquals(SOURCE, hosts.owner(kind, id));

            hosts.sourceStore.clearReadFailure(key);
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            awaitCondition(
                    () -> {
                        try {
                            return SOURCE.toString().equals(await(hosts.requestObject(kind, id)));
                        } catch (Exception ignored) {
                            return false;
                        }
                    });
            assertTrue(await(hosts.beginRemove(kind, id)));
            awaitCondition(() -> hosts.owner(kind, id) == null);
        }
    }

    /** The app may ask again before the next heartbeat. That call settles the first one. */
    @ParameterizedTest
    @CsvSource({
        "ACTOR,true", "ACTOR,false",
        "SPOT_WIDE_SPOT,true", "SPOT_WIDE_SPOT,false",
        "INSTANCE_SPOT,true", "INSTANCE_SPOT,false"
    })
    void askingAgainBeforeTheHeartbeatFinishesAnUncertainClosing(Kind kind, boolean committed)
            throws Exception {
        try (var hosts = new Hosts(false)) {
            String id = hosts.createOnSource(kind, "ask-again");
            ZLinkStoreKey key = storeKey(kind, id);
            var remove = hosts.removal(kind, id);
            hosts.sourceStore.failNextPutAndReads(
                    key, new IllegalStateException("store unavailable"), committed);
            assertThrows(ExecutionException.class, () -> await(remove.get()));
            assertEquals(SOURCE, hosts.owner(kind, id));

            hosts.sourceStore.clearReadFailure(key);
            assertTrue(await(remove.get()));
            awaitCondition(() -> hosts.owner(kind, id) == null);

            // Nothing of the removed object is left for a new one with its ID.
            hosts.create(kind, id);
            assertEquals(SOURCE, hosts.owner(kind, id));
            assertTrue(await(hosts.beginRemove(kind, id)));
            awaitCondition(() -> hosts.owner(kind, id) == null);
        }
    }

    /** A host that stops before the next heartbeat ends the object itself. */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void aHostStopsWithAnUncertainClosing(Kind kind) throws Exception {
        try (var hosts = new Hosts(true)) {
            String id = hosts.createOnSource(kind, "stop");
            ZLinkStoreKey key = storeKey(kind, id);
            hosts.sourceStore.failNextPutAndReads(
                    key, new IllegalStateException("store unavailable"), false);
            assertThrows(ExecutionException.class, () -> await(hosts.beginRemove(kind, id)));

            hosts.sourceStore.clearReadFailure(key);
            await(hosts.source.closeAsync());
        }
    }

    /**
     * After an uncertain first Spot {@code Close}, host relocation starting while the second {@code
     * Close} CAS is in flight follows the second attempt instead of failing with the stale
     * exception.
     */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"SPOT_WIDE_SPOT", "INSTANCE_SPOT"})
    void secondCloseInFlightGuidesRelocationAfterUncertainFirstClose(Kind kind) throws Exception {
        try (var hosts = new Hosts(true)) {
            String closingId = hosts.createOnSource(kind, "retry-close");
            String keeper = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "keeper");
            ZLinkStoreKey key = storeKey(kind, closingId);
            var outage = new IllegalStateException("store unavailable");
            hosts.sourceStore.failNextPutAndReads(key, outage, false);

            var first =
                    assertThrows(
                            ExecutionException.class,
                            () -> await(hosts.beginRemove(kind, closingId)));
            assertTrue(
                    ZLinkRelocationClosingRace.isUncertainCommit(first.getCause()),
                    () -> "unexpected failure: " + first.getCause());

            hosts.sourceStore.clearReadFailure(key);
            var secondCasGate = new Gate();
            hosts.sourceStore.holdNextPut(key, secondCasGate);
            var secondClose = hosts.beginRemove(kind, closingId).toCompletableFuture();
            await(secondCasGate.entered);

            var relocation = hosts.relocate(WAIT).toCompletableFuture();
            assertFalse(relocation.isDone());

            secondCasGate.release.complete(null);
            assertTrue(await(secondClose));
            assertRelocated(relocation);
            assertEquals(TARGET, hosts.owner(Kind.SPOT_WIDE_SPOT, keeper));
            awaitCondition(() -> hosts.owner(kind, closingId) == null);
        }
    }

    /**
     * After an uncertain {@code Closing} CAS, discarding the object and rejoining an empty Store
     * allows creating the same ID again, handling messages, and closing it cleanly.
     */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void discardedUncertainClosingAllowsRecreateAndMessagesAfterStoreRejoin(Kind kind)
            throws Exception {
        var replaceable = new ZLinkReplaceableStore();
        try (var hosts = new Hosts(replaceable, false)) {
            String id = hosts.createOnSource(kind, "rejoin");
            ZLinkStoreKey key = storeKey(kind, id);
            var outage = new IllegalStateException("store unavailable");
            hosts.sourceStore.failNextPutAndReads(key, outage, false);

            var first =
                    assertThrows(
                            ExecutionException.class, () -> await(hosts.beginRemove(kind, id)));
            assertTrue(
                    ZLinkRelocationClosingRace.isUncertainCommit(first.getCause()),
                    () -> "unexpected failure: " + first.getCause());
            assertEquals(SOURCE, hosts.owner(kind, id));

            hosts.sourceStore.clearReadFailure(key);
            replaceable.empty();
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(hosts.source));
            assertEquals(null, hosts.owner(kind, id));

            hosts.create(kind, id);
            assertEquals(SOURCE, hosts.owner(kind, id));
            assertEquals(SOURCE.toString(), await(hosts.requestObject(kind, id)));
            assertTrue(await(hosts.beginRemove(kind, id)));
            awaitCondition(() -> hosts.owner(kind, id) == null);
        }
    }

    /**
     * A delayed {@code READY} read from a discarded object's closing check does not interfere with
     * a new object created with the same ID after rejoining an empty Store.
     */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void lateReadyAfterDiscardDoesNotTouchNewObject(Kind kind) throws Exception {
        var replaceable = new ZLinkReplaceableStore();
        try (var hosts = new Hosts(replaceable, false)) {
            String id = hosts.createOnSource(kind, "late-ready");
            ZLinkStoreKey key = storeKey(kind, id);
            var outage = new IllegalStateException("store unavailable");
            hosts.sourceStore.failNextPutAndReads(key, outage, false);

            var first =
                    assertThrows(
                            ExecutionException.class, () -> await(hosts.beginRemove(kind, id)));
            assertTrue(
                    ZLinkRelocationClosingRace.isUncertainCommit(first.getCause()),
                    () -> "unexpected failure: " + first.getCause());

            hosts.sourceStore.clearReadFailure(key);
            var readGate = new Gate();
            hosts.sourceStore.holdNextRead(key, readGate);
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            await(readGate.entered);

            replaceable.empty();
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(hosts.source));
            assertEquals(null, hosts.owner(kind, id));

            hosts.create(kind, id);
            assertEquals(SOURCE, hosts.owner(kind, id));
            assertEquals(SOURCE.toString(), await(hosts.requestObject(kind, id)));

            var newCasGate = new Gate();
            hosts.sourceStore.holdNextPut(key, newCasGate);
            var newRemove = hosts.beginRemove(kind, id).toCompletableFuture();
            await(newCasGate.entered);

            readGate.release.complete(null);
            assertFalse(newRemove.isDone());

            newCasGate.release.complete(null);
            assertTrue(await(newRemove));
            awaitCondition(() -> hosts.owner(kind, id) == null);
        }
    }

    /** Recreating the same ID succeeds after an ownership change and local lifecycle settle. */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void recreatesSameIdAfterOwnershipChange(Kind kind) throws Exception {
        var replaceable = new ZLinkReplaceableStore();
        try (var hosts = new Hosts(replaceable, false)) {
            String id = hosts.createOnSource(kind, "rejoin-inflight");
            ZLinkStoreKey key = storeKey(kind, id);
            var casGate = new Gate();
            hosts.sourceStore.holdNextPut(key, casGate);

            var closing = hosts.beginRemove(kind, id).toCompletableFuture();
            await(casGate.entered);

            replaceable.empty();
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(hosts.source));
            assertEquals(null, hosts.owner(kind, id));

            casGate.release.complete(null);
            await(closing.handle((ignored, failure) -> null));

            hosts.create(kind, id);
            assertEquals(SOURCE, hosts.owner(kind, id));
            assertEquals(SOURCE.toString(), await(hosts.requestObject(kind, id)));
            assertTrue(await(hosts.beginRemove(kind, id)));
            awaitCondition(() -> hosts.owner(kind, id) == null);
        }
    }

    /** Recreating the same ID waits for the preceding local generation to finish. */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"ACTOR", "SPOT_WIDE_SPOT"})
    void recreateWaitsForPrecedingLocalGeneration(Kind kind) throws Exception {
        var replaceable = new ZLinkReplaceableStore();
        try (var hosts = new Hosts(replaceable, false)) {
            String id = hosts.createOnSource(kind, "rejoin-wait");
            String authorityKey = authorityKey(kind, id);
            ZLinkStoreKey key = storeKey(kind, id);
            var casGate = new Gate();
            hosts.sourceStore.holdNextPut(key, casGate);

            var closing = hosts.beginRemove(kind, id).toCompletableFuture();
            await(casGate.entered);

            replaceable.empty();
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(hosts.source));
            assertEquals(null, hosts.owner(kind, id));

            var locationRuntime = ZLinkFrameworkRuntimeTestAccess.locationRuntime(hosts.source);
            assertEquals(1, ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime));
            var recreate = hosts.beginCreate(kind, id, WAIT).toCompletableFuture();
            awaitCondition(
                    () ->
                            ZLinkLocationRuntimeTestAccess.hasLocalWaiter(
                                    locationRuntime, authorityKey));
            assertFalse(recreate.isDone());

            casGate.release.complete(null);
            await(closing.handle((ignored, failure) -> null));
            await(recreate);
            awaitCondition(
                    () ->
                            ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime)
                                    == 0);

            assertEquals(SOURCE, hosts.owner(kind, id));
            assertEquals(SOURCE.toString(), await(hosts.requestObject(kind, id)));
            assertTrue(await(hosts.beginRemove(kind, id)));
            awaitCondition(() -> hosts.owner(kind, id) == null);
        }
    }

    /** A creation that hits its deadline while waiting leaves no local waiter behind. */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void recreateDeadlineLeavesNoLocalWaiter(Kind kind) throws Exception {
        var replaceable = new ZLinkReplaceableStore();
        try (var hosts = new Hosts(replaceable, false)) {
            String id = hosts.createOnSource(kind, "rejoin-timeout");
            String authorityKey = authorityKey(kind, id);
            ZLinkStoreKey key = storeKey(kind, id);
            var casGate = new Gate();
            hosts.sourceStore.holdNextPut(key, casGate);

            var closing = hosts.beginRemove(kind, id).toCompletableFuture();
            await(casGate.entered);

            replaceable.empty();
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(hosts.source));
            assertEquals(null, hosts.owner(kind, id));

            var locationRuntime = ZLinkFrameworkRuntimeTestAccess.locationRuntime(hosts.source);
            var recreate =
                    hosts.beginCreate(kind, id, Duration.ofMillis(150)).toCompletableFuture();
            var failure = assertThrows(ExecutionException.class, () -> await(recreate));
            var frameworkFailure =
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, frameworkFailure.kind());
            awaitCondition(
                    () ->
                            ZLinkLocationRuntimeTestAccess.localWaiterCount(
                                            locationRuntime, authorityKey)
                                    == 0);

            casGate.release.complete(null);
            await(closing.handle((ignored, ignoredFailure) -> null));
            awaitCondition(
                    () ->
                            ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime)
                                    == 0);
        }
    }

    /** Recreating the same ID succeeds after a committed close finishes. */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void recreateFollowsFinishedClose(Kind kind) throws Exception {
        var replaceable = new ZLinkReplaceableStore();
        try (var hosts = new Hosts(replaceable, false)) {
            String id = hosts.createOnSource(kind, "rejoin-committed");
            ZLinkStoreKey key = storeKey(kind, id);
            Gate gate;
            CompletableFuture<Boolean> closing;
            if (kind == Kind.ACTOR) {
                var casGate = new Gate();
                gate = new Gate();
                hosts.sourceStore.holdNextPut(key, casGate);
                closing = hosts.beginRemove(kind, id).toCompletableFuture();
                await(casGate.entered);
                hosts.sourceStore.holdNextReadBefore(key, gate);
                casGate.release.complete(null);
                await(gate.entered);
            } else {
                gate = gate("closing:" + id);
                closing = hosts.beginRemove(kind, id).toCompletableFuture();
                await(gate.entered);
            }

            replaceable.empty();
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(hosts.source));
            assertEquals(null, hosts.owner(kind, id));

            var locationRuntime = ZLinkFrameworkRuntimeTestAccess.locationRuntime(hosts.source);
            assertEquals(1, ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime));

            gate.release.complete(null);
            assertTrue(await(closing));
            awaitCondition(
                    () ->
                            ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime)
                                    == 0);

            hosts.create(kind, id);

            assertEquals(SOURCE, hosts.owner(kind, id));
            assertEquals(SOURCE.toString(), await(hosts.requestObject(kind, id)));
            assertTrue(await(hosts.beginRemove(kind, id)));
            awaitCondition(() -> hosts.owner(kind, id) == null);
        }
    }

    /** A failed committed close releases its local generation slot. */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void failedCloseReleasesLocalGeneration(Kind kind) throws Exception {
        var replaceable = new ZLinkReplaceableStore();
        var hosts = new Hosts(replaceable, false);
        try {
            String id = hosts.createOnSource(kind, "failed-close");
            ZLinkStoreKey key = storeKey(kind, id);
            Gate gate;
            CompletableFuture<Boolean> closing;
            if (kind == Kind.ACTOR) {
                var casGate = new Gate();
                gate = new Gate();
                hosts.sourceStore.holdNextPut(key, casGate);
                closing = hosts.beginRemove(kind, id).toCompletableFuture();
                await(casGate.entered);
                hosts.sourceStore.holdNextReadBefore(key, gate);
                casGate.release.complete(null);
                await(gate.entered);
            } else {
                gate = gate("closing:" + id);
                closing = hosts.beginRemove(kind, id).toCompletableFuture();
                await(gate.entered);
            }

            replaceable.empty();
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(hosts.source));
            assertEquals(null, hosts.owner(kind, id));

            var locationRuntime = ZLinkFrameworkRuntimeTestAccess.locationRuntime(hosts.source);
            assertEquals(1, ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime));

            hosts.sourceStore.failReads(key, new IllegalStateException("store read failed"));
            gate.release.complete(null);
            await(closing.handle((ignored, failure) -> null));
            awaitCondition(
                    () ->
                            ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime)
                                    == 0);
            hosts.sourceStore.clearReadFailure(key);
        } finally {
            try {
                hosts.close();
            } catch (ZLinkFrameworkShutdown.Failure expected) {
                // Injected committed-close Store failure surfaces during host shutdown.
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void actorDestroyedDuringAuthorityReadIsSkipped(boolean prepare) throws Exception {
        try (var hosts = new Hosts(true)) {
            String id = hosts.createOnSource(Kind.ACTOR, "closed");
            var remove = hosts.removal(Kind.ACTOR, id);
            var key = storeKey(Kind.ACTOR, id);
            var read = new Gate();
            hosts.sourceStore.holdNextReadBefore(key, read);
            var relocation = hosts.relocate(WAIT);
            await(read.entered);
            if (prepare) {
                var next = new Gate();
                hosts.sourceStore.holdNextReadBefore(key, next);
                read.release.complete(null);
                read = next;
                await(read.entered);
            }
            try {
                assertTrue(await(remove.get()));
                awaitCondition(() -> hosts.owner(Kind.ACTOR, id) == null);
                awaitCondition(() -> hosts.source.actors().destroyClosingDecision(id) == null);
            } finally {
                read.release.complete(null);
            }
            assertRelocated(relocation);
            assertEquals(null, hosts.owner(Kind.ACTOR, id));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void missingActorAuthorityWithLiveLeaseDependsOnLocalFence(boolean fenced) throws Exception {
        try (var hosts = new Hosts(new ZLinkReplaceableStore(), true, Duration.ofMinutes(5))) {
            String actorId = hosts.createOnSource(Kind.ACTOR, "missing");
            var capture = gate("capture:" + actorId);
            var relocation = hosts.relocate(WAIT);
            await(capture.entered);
            var runtime = ZLinkFrameworkRuntimeTestAccess.locationRuntime(hosts.source);
            var owner = runtime.currentOwnerToken();
            hosts.sourceStore.missingKey = storeKey(Kind.ACTOR, actorId);
            var cleanup = new Gate();
            var disposal =
                    fenced
                            ? CompletableFuture.runAsync(
                                    () ->
                                            ZLinkLocationRuntimeTestAccess.discardAfterFence(
                                                    runtime,
                                                    authorityKey(Kind.ACTOR, actorId),
                                                    () -> {
                                                        cleanup.entered.complete(null);
                                                        cleanup.release.join();
                                                    }))
                            : CompletableFuture.completedFuture(null);
            try {
                if (fenced) await(cleanup.entered);
                capture.release.completeExceptionally(new IllegalStateException("move aborted"));
                var result = await(relocation);
                assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome());
                assertEquals(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, result.reason());
                assertTrue(runtime.holdsOwnerLease(owner));
                assertEquals(
                        fenced
                                ? ZLinkFrameworkRuntimeState.SERVING
                                : ZLinkFrameworkRuntimeState.ERROR,
                        hosts.source.state());
            } finally {
                hosts.sourceStore.missingKey = null;
                cleanup.release.complete(null);
                await(disposal);
            }
        }
    }

    /** Recreating the same ID succeeds after an ended Actor move without another renewal. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void recreateFollowsEndedActorMoveWithoutExtraRenewal(boolean completeOnLocationLane)
            throws Exception {
        var replaceable = new ZLinkReplaceableStore();
        try (var hosts = new Hosts(replaceable, true, Duration.ofMinutes(5))) {
            String actorId = hosts.createOnSource(Kind.ACTOR, "mover");
            var captureGate = gate("capture:" + actorId);
            // Keep the batch open so descriptor rollback runs outside the location lane.
            var sibling =
                    completeOnLocationLane
                            ? gate("capture:" + hosts.createOnSource(Kind.ACTOR, "sibling"))
                            : null;
            var relocating = hosts.relocate(WAIT).toCompletableFuture();
            await(captureGate.entered);
            if (sibling != null) await(sibling.entered);

            var locationRuntime = ZLinkFrameworkRuntimeTestAccess.locationRuntime(hosts.source);
            replaceable.empty();
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(hosts.source)));
            assertTrue(ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(hosts.source));
            assertEquals(null, hosts.owner(Kind.ACTOR, actorId));
            assertEquals(
                    sibling == null ? 1 : 2,
                    ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime));

            Runnable abortMove =
                    () ->
                            captureGate.release.completeExceptionally(
                                    new IllegalStateException("move aborted"));
            if (sibling == null) {
                // Hold the discard turn until rollback also queues its owner lookup.
                // The missing authority is observed before local disposal runs.
                var lane = new Gate();
                var held =
                        ZLinkLocationRuntimeTestAccess.holdStateLane(
                                locationRuntime, lane.entered, lane.release);
                await(lane.entered);
                var aborted = CompletableFuture.runAsync(abortMove);
                try {
                    awaitCondition(
                            () -> ZLinkLocationRuntimeTestAccess.queuedTurns(locationRuntime) >= 2);
                } finally {
                    lane.release.complete(null);
                }
                await(held);
                await(aborted);
            } else {
                ZLinkLocationRuntimeTestAccess.runOnStateLane(locationRuntime, abortMove);
                sibling.release.completeExceptionally(new IllegalStateException("sibling aborted"));
            }
            var result = await(relocating);
            assertEquals(
                    ZLinkFrameworkRelocationOutcome.BLOCKED, result.outcome(), result::toString);
            assertEquals(
                    ZLinkFrameworkRelocationReason.RELOCATION_FAILED,
                    result.reason(),
                    result::toString);
            assertEquals(ZLinkFrameworkRuntimeState.ERROR, hosts.source.state());
            awaitCondition(
                    () ->
                            ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime)
                                    == 0);

            awaitCondition(
                    () -> {
                        try {
                            return await(
                                            ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(
                                                    hosts.target))
                                    && ZLinkFrameworkRuntimeTestAccess.ownerAdmissionOpen(
                                            hosts.target);
                        } catch (Exception failure) {
                            throw new AssertionError(failure);
                        }
                    });
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    await(
                            hosts.target
                                    .actorManager()
                                    .create(actorId, "actor")
                                    .timeout(WAIT)
                                    .submit()));
            // Store replacement lost the source owner lease and ended relocation in ERROR,
            // so placement picks target.
            RoutingId owner = hosts.owner(Kind.ACTOR, actorId);
            assertEquals(TARGET, owner);
            assertEquals(owner.toString(), await(hosts.requestObject(Kind.ACTOR, actorId)));
            assertTrue(await(hosts.beginRemove(Kind.ACTOR, actorId)));
            awaitCondition(() -> hosts.owner(Kind.ACTOR, actorId) == null);
            awaitCondition(
                    () ->
                            ZLinkLocationRuntimeTestAccess.localGenerationCount(locationRuntime)
                                    == 0);
        }
    }

    private static String authorityKey(Kind kind, String id) {
        return kind == Kind.ACTOR
                ? ZLinkAuthorityKeyCodec.actor(id)
                : ZLinkAuthorityKeyCodec.spot(id);
    }

    private static ZLinkStoreKey storeKey(Kind kind, String id) {
        return ZLinkAuthorityKeyCodec.storeKey(authorityKey(kind, id));
    }

    private static void assertRelocated(CompletionStage<ZLinkFrameworkRelocationResult> relocation)
            throws Exception {
        var result = await(relocation);
        assertEquals(
                ZLinkFrameworkRelocationOutcome.RELOCATED, result.outcome(), result.toString());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    private static void awaitCondition(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "the condition was not met");
            Thread.onSpinWait();
        }
    }

    private static Gate gate(String key) {
        var gate = new Gate();
        GATES.put(key, gate);
        return gate;
    }

    private static CompletionStage<Void> pass(String key) {
        var gate = GATES.get(key);
        if (gate == null) return CompletableFuture.completedFuture(null);
        gate.entered.complete(null);
        return gate.release;
    }

    private static final class Gate {
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
    }

    private static final class Hosts implements AutoCloseable {
        final InterceptingStore sourceStore;
        final InterceptingStore sharedStore;
        final ZLinkFrameworkRuntime source;
        final ZLinkFrameworkRuntime target;
        private final ZLinkProviderLocationRepository repository;
        private int nextId;

        Hosts(boolean withTarget) throws Exception {
            this(new ZLinkInMemoryLocationRepository(), withTarget);
        }

        Hosts(ZLinkLocationStore locations, boolean withTarget) throws Exception {
            this(locations, withTarget, null);
        }

        Hosts(ZLinkLocationStore locations, boolean withTarget, Duration renewInterval)
                throws Exception {
            sharedStore = new InterceptingStore(locations);
            repository = new ZLinkProviderLocationRepository(locations);
            sourceStore = new InterceptingStore(sharedStore);
            source =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            options(SOURCE, sourceStore, null, renewInterval));
            awaitReady(source);
            if (withTarget) {
                target =
                        ZLinkFrameworkRuntimeTestAccess.start(
                                options(
                                        TARGET,
                                        sharedStore,
                                        source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                                .endpoint(),
                                        renewInterval));
                awaitReady(target);
                for (var host : java.util.List.of(source, target)) {
                    try (var ready =
                            ZLinkRelocationObservationPublicTest.observe(
                                    host.routeMeshRuntime().observe(MESH, 8),
                                    status -> status.isReady() && status.readyPeerCount() > 0)) {
                        await(ready.result);
                    }
                }
            } else {
                target = null;
            }
        }

        CompletionStage<ZLinkFrameworkRelocationResult> relocate(Duration deadline) {
            return source.relocate(
                    new ZLinkFrameworkRelocationOptions(
                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE, null, deadline));
        }

        String createPerActorOnSource(String name) throws Exception {
            for (int attempt = 0; attempt < 64; attempt++) {
                String id = name + "-" + nextId++;
                await(source.spotManager().getOrCreate(id, "per-actor").submit());
                if (SOURCE.equals(owner(Kind.SPOT_WIDE_SPOT, id))) return id;
            }
            return fail("no placement selected the source");
        }

        String createOnSource(Kind kind, String name) throws Exception {
            for (int attempt = 0; attempt < 64; attempt++) {
                String id = name + "-" + nextId++;
                create(kind, id);
                if (SOURCE.equals(owner(kind, id))) return id;
            }
            return fail("no placement selected the source");
        }

        void create(Kind kind, String id) throws Exception {
            await(beginCreate(kind, id, WAIT));
        }

        CompletionStage<?> beginCreate(Kind kind, String id, Duration timeout) {
            return switch (kind) {
                case ACTOR ->
                        source.actorManager()
                                .create(id, "actor")
                                .timeout(timeout)
                                .submit()
                                .thenApply(
                                        result ->
                                                assertInstanceOf(
                                                        ZLinkActorCreateResult.Created.class,
                                                        result));
                case SPOT_WIDE_SPOT ->
                        source.spotManager().getOrCreate(id, "spot-wide").timeout(timeout).submit();
                case INSTANCE_SPOT -> {
                    var caller = target != null ? target : source;
                    yield caller.route()
                            .requestToSpot(id, new Touch())
                            .instanceSpot("instance")
                            .inMesh(MESH)
                            .timeout(timeout)
                            .submit(String.class);
                }
            };
        }

        CompletionStage<Boolean> beginRemove(Kind kind, String id) throws Exception {
            return removal(kind, id).get();
        }

        /** The removal of the object that has the ID now, which the app can ask for again. */
        Supplier<CompletionStage<Boolean>> removal(Kind kind, String id) throws Exception {
            return switch (kind) {
                case ACTOR -> {
                    ActorRef ref = await(source.actorManager().find(id)).orElseThrow();
                    yield () -> source.actorManager().destroy(ref);
                }
                case SPOT_WIDE_SPOT -> {
                    SpotRef ref = await(source.spotManager().find(id)).orElseThrow();
                    yield () -> source.spotManager().close(ref);
                }
                case INSTANCE_SPOT -> {
                    var context = INSTANCE_CONTEXTS.get(id);
                    if (context == null) {
                        throw new IllegalStateException("missing instance context: " + id);
                    }
                    yield context::close;
                }
            };
        }

        CompletionStage<String> requestObject(Kind kind, String id) {
            return switch (kind) {
                case ACTOR ->
                        source.actorClient()
                                .requestToActor(id, new Touch())
                                .timeout(WAIT)
                                .submit(String.class);
                case SPOT_WIDE_SPOT ->
                        source.route()
                                .requestToSpot(id, new Touch())
                                .inMesh(MESH)
                                .timeout(WAIT)
                                .submit(String.class);
                case INSTANCE_SPOT ->
                        source.route()
                                .requestToSpot(id, new Touch())
                                .instanceSpot("instance")
                                .inMesh(MESH)
                                .timeout(WAIT)
                                .submit(String.class);
            };
        }

        RoutingId owner(Kind kind, String id) {
            var read =
                    repository
                            .read(
                                    kind == Kind.ACTOR
                                            ? ZLinkAuthorityKeyCodec.actor(id)
                                            : ZLinkAuthorityKeyCodec.spot(id),
                                    () -> false)
                            .toCompletableFuture()
                            .join();
            return read instanceof ZLinkAuthoritySnapshot snapshot
                    ? snapshot.allocation().descriptor().rid()
                    : null;
        }

        @Override
        public void close() {
            GATES.values().forEach(gate -> gate.release.complete(null));
            sourceStore.releaseAll();
            sharedStore.releaseAll();
            try {
                if (target != null) target.close();
            } finally {
                source.close();
            }
        }
    }

    private record KeyedGate(ZLinkStoreKey key, Gate gate) {}

    private record KeyedFailure(
            ZLinkStoreKey key, RuntimeException failure, boolean afterCommit, boolean failReads) {}

    private static final class InterceptingStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private volatile ZLinkStoreKey missingKey;
        private final AtomicReference<KeyedGate> heldDelete = new AtomicReference<>();
        private final AtomicReference<KeyedGate> heldPut = new AtomicReference<>();
        private final AtomicReference<KeyedGate> heldRead = new AtomicReference<>();
        private final AtomicReference<KeyedGate> heldReadBefore = new AtomicReference<>();
        private final AtomicReference<KeyedFailure> putFailure = new AtomicReference<>();
        private final Map<ZLinkStoreKey, RuntimeException> readFailures = new ConcurrentHashMap<>();

        InterceptingStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        void holdDelete(ZLinkStoreKey key, Gate gate) {
            heldDelete.set(new KeyedGate(key, gate));
        }

        void holdNextPut(ZLinkStoreKey key, Gate gate) {
            heldPut.set(new KeyedGate(key, gate));
        }

        void holdNextRead(ZLinkStoreKey key, Gate gate) {
            heldRead.set(new KeyedGate(key, gate));
        }

        void holdNextReadBefore(ZLinkStoreKey key, Gate gate) {
            heldReadBefore.set(new KeyedGate(key, gate));
        }

        void failNextPut(ZLinkStoreKey key, RuntimeException failure) {
            putFailure.set(new KeyedFailure(key, failure, false, false));
        }

        void failNextPutAfterCommit(ZLinkStoreKey key, RuntimeException failure) {
            putFailure.set(new KeyedFailure(key, failure, true, false));
        }

        void failNextPutAndReads(ZLinkStoreKey key, RuntimeException failure, boolean afterCommit) {
            putFailure.set(new KeyedFailure(key, failure, afterCommit, true));
        }

        void failReads(ZLinkStoreKey key, RuntimeException failure) {
            readFailures.put(key, failure);
        }

        void clearReadFailure(ZLinkStoreKey key) {
            readFailures.remove(key);
        }

        void releaseAll() {
            var held = heldDelete.getAndSet(null);
            if (held != null) held.gate().release.complete(null);
            var put = heldPut.getAndSet(null);
            if (put != null) put.gate().release.complete(null);
            var read = heldRead.getAndSet(null);
            if (read != null) read.gate().release.complete(null);
            var readBefore = heldReadBefore.getAndSet(null);
            if (readBefore != null) readBefore.gate().release.complete(null);
            readFailures.clear();
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (key.equals(missingKey)) {
                return CompletableFuture.completedFuture(
                        new ZLinkStoreReadMissing(java.time.Instant.now()));
            }
            var failure = readFailures.get(key);
            if (failure != null) {
                return CompletableFuture.failedFuture(failure);
            }
            var readBefore = heldReadBefore.get();
            if (readBefore != null
                    && readBefore.key().equals(key)
                    && heldReadBefore.compareAndSet(readBefore, null)) {
                readBefore.gate().entered.complete(null);
                return readBefore
                        .gate()
                        .release
                        .thenCompose(
                                ignored -> {
                                    var delayedFailure = readFailures.get(key);
                                    if (delayedFailure != null) {
                                        return CompletableFuture.failedFuture(delayedFailure);
                                    }
                                    return delegate.read(key, cancellation);
                                });
            }
            var read = heldRead.get();
            if (read != null && read.key().equals(key) && heldRead.compareAndSet(read, null)) {
                return delegate.read(key, cancellation)
                        .thenCompose(
                                result -> {
                                    read.gate().entered.complete(null);
                                    return read.gate().release.thenApply(ignored -> result);
                                });
            }
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            var put = heldPut.get();
            if (put != null
                    && request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation.key().equals(put.key())
                                                    && mutation instanceof ZLinkStorePut)
                    && heldPut.compareAndSet(put, null)) {
                put.gate().entered.complete(null);
                return put.gate()
                        .release
                        .thenCompose(ignored -> delegate.write(request, cancellation));
            }
            var failure = putFailure.get();
            if (failure != null
                    && request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation.key().equals(failure.key())
                                                    && mutation instanceof ZLinkStorePut)
                    && putFailure.compareAndSet(failure, null)) {
                if (failure.failReads()) {
                    readFailures.put(failure.key(), failure.failure());
                }
                if (!failure.afterCommit()) {
                    return CompletableFuture.failedFuture(failure.failure());
                }
                return delegate.write(request, cancellation)
                        .thenCompose(ignored -> CompletableFuture.failedFuture(failure.failure()));
            }
            var delete = heldDelete.get();
            if (delete != null
                    && request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation.key().equals(delete.key())
                                                    && mutation instanceof ZLinkStoreDelete)
                    && heldDelete.compareAndSet(delete, null)) {
                delete.gate().entered.complete(null);
                return delete.gate()
                        .release
                        .thenCompose(ignored -> delegate.write(request, cancellation));
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid, ZLinkLocationStore locations, String peer, Duration renewInterval) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureLocations().setRouteCacheMaxAge(Duration.ZERO);
        if (renewInterval != null) {
            options.configureLocations().setOwnerIsolationTimeout(renewInterval.multipliedBy(4));
            options.configureLocations().setOwnerLeaseTtl(renewInterval.multipliedBy(2));
            options.configureLocations().setOwnerLeaseRenewInterval(renewInterval);
        }
        var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        if (peer != null) node.peerConnections().connect(peer);
        var objects = node.objects().server();
        objects.addEntrySpot(Lobby.class);
        objects.addActorFactory(
                "actor",
                Player.class,
                PlayerFactory.class,
                f -> f.preserveStateWith(PlayerAdapter.class));
        objects.addSpotFactory(
                "per-actor",
                PerActorRoom.class,
                f -> {
                    f.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                    f.recreateOnRelocation();
                });
        objects.addSpotFactory(
                "spot-wide", WideRoom.class, f -> f.preserveStateWith(WideRoomAdapter.class));
        objects.addInstanceSpotFactory(
                "instance", LiveInstance.class, f -> f.preserveStateWith(InstanceAdapter.class));
        return options;
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        if (!runtime.isReady()) {
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        }
        assertTrue(runtime.isReady());
    }

    public record Touch() {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class PlayerAdapter implements ZLinkActorRelocationAdapter<Player> {
        @Override
        public CompletionStage<byte[]> capture(
                Player actor, ZLinkRelocationCancellation cancellation) {
            return pass("capture:" + actor.context().actorId())
                    .thenApply(ignored -> "player".getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public CompletionStage<Void> restore(
                Player actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(PlayerTouchHandler.class);
        }

        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                Player actor, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerTouchHandler {
        @ZLinkSpotActorRequest
        public CompletionStage<String> touch(
                Lobby entry, Player actor, ZLinkMessageContext context, Touch request) {
            return CompletableFuture.completedFuture(entry.context().nodeRid().toString());
        }
    }

    public record PerActorRoom(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record WideRoom(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(WideRoomTouchHandler.class);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            return pass("closing:" + context.spotId());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class WideRoomTouchHandler
            implements ZLinkSpotRequestHandler<WideRoom, Touch, String> {
        @Override
        public CompletionStage<String> handle(WideRoom spot, Touch request) {
            return CompletableFuture.completedFuture(spot.context().nodeRid().toString());
        }
    }

    public static final class WideRoomAdapter implements ZLinkSpotRelocationAdapter<WideRoom> {
        @Override
        public CompletionStage<byte[]> capture(
                WideRoom spot, ZLinkRelocationCancellation cancellation) {
            return pass("capture:" + spot.context().spotId())
                    .thenApply(ignored -> "wide".getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public CompletionStage<Void> restore(
                WideRoom spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record LiveInstance(ZLinkInstanceSpotContext context) implements ZLinkInstanceSpot {
        public LiveInstance {
            if (context.nodeRid().equals(SOURCE)) {
                INSTANCE_CONTEXTS.put(context.spotId(), context);
            }
        }

        @Override
        public void configure() {
            context.handlers().addPacket(TouchHandler.class);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            return pass("closing:" + context.spotId());
        }
    }

    public static final class InstanceAdapter implements ZLinkSpotRelocationAdapter<LiveInstance> {
        @Override
        public CompletionStage<byte[]> capture(
                LiveInstance spot, ZLinkRelocationCancellation cancellation) {
            return pass("capture:" + spot.context().spotId())
                    .thenApply(ignored -> "instance".getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public CompletionStage<Void> restore(
                LiveInstance spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class TouchHandler
            implements ZLinkSpotRequestHandler<LiveInstance, Touch, String> {
        @Override
        public CompletionStage<String> handle(LiveInstance spot, Touch request) {
            return CompletableFuture.completedFuture(spot.context().nodeRid().toString());
        }
    }
}
