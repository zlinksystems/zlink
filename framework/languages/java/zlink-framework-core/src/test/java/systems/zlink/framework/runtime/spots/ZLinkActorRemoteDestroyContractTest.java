package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.spots.ZLinkActorDestroyContractTest.ACTOR_ID;
import static systems.zlink.framework.runtime.spots.ZLinkActorDestroyContractTest.MESH;
import static systems.zlink.framework.runtime.spots.ZLinkActorDestroyContractTest.await;
import static systems.zlink.framework.runtime.spots.ZLinkActorDestroyContractTest.frameworkFailure;
import static systems.zlink.framework.runtime.spots.ZLinkActorDestroyContractTest.recreate;
import static systems.zlink.framework.runtime.spots.ZLinkRemoteSpotRequestFixture.intercept;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDelete;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * Actor destroy called on a node that does not run the Actor: one test for each row of the
 * observation table at the end of Actor model §6.8. The row of a {@code Closing} record whose owner
 * has ended is {@link
 * ZLinkActorDestroyContractTest#remoteDestroyReleasesClosingAfterOwnerLeaseEnds}.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class ZLinkActorRemoteDestroyContractTest {
    private static final String KEY = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);

    @Test
    void missingAuthorityReturnsFalseWithoutACommand() throws Exception {
        try (var hosts = new Hosts()) {
            hosts.endActor();
            assertFalse(await(hosts.destroy()));
            assertEquals(0, hosts.sends.get());
        }
    }

    @Test
    void otherGenerationIsRejectedWithoutACommand() throws Exception {
        try (var hosts = new Hosts()) {
            hosts.endActor();
            recreate(hosts.owner);
            assertFailure(ZLinkFrameworkErrorKind.INVALID_OPERATION, hosts.destroy());
            assertEquals(0, hosts.sends.get());
        }
    }

    @Test
    void sealedAuthorityIsUnavailableWithoutACommand() throws Exception {
        try (var hosts = new Hosts()) {
            hosts.callerView.authority = read -> sealed((ZLinkAuthoritySnapshot) read);
            assertFailure(ZLinkFrameworkErrorKind.UNAVAILABLE, hosts.destroy());
            assertEquals(0, hosts.sends.get());
        }
    }

    @Test
    void readyAuthorityOfAnEndedOwnerIsUnavailableWithoutACommand() throws Exception {
        try (var hosts = new Hosts()) {
            hosts.callerView.leaseMissingOf = hosts.record().ownerId();
            assertFailure(ZLinkFrameworkErrorKind.UNAVAILABLE, hosts.destroy());
            assertEquals(0, hosts.sends.get());
            assertTrue(hosts.record().steadyReady());
        }
    }

    @Test
    void closingReturnsTrueWhileTheOwnerStillHoldsTheRecord() throws Exception {
        try (var hosts = new Hosts()) {
            hosts.delete = new CompletableFuture<>();
            assertTrue(await(hosts.destroy()), "Closing observed after the command");
            await(hosts.deleteReached);
            assertEquals(1, hosts.sends.get());
            var closing = hosts.record();
            assertTrue(closing.actorClosing());

            assertTrue(await(hosts.destroy()), "Closing read before the command");
            assertEquals(1, hosts.sends.get());
            assertEquals(closing.storeVersion(), hosts.record().storeVersion());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void recordGoneOrReplacedAfterTheCommandReturnsTrue(boolean replaced) throws Exception {
        try (var hosts = new Hosts()) {
            hosts.send =
                    () ->
                            CompletableFuture.runAsync(
                                    () -> {
                                        try {
                                            hosts.endActor();
                                            if (replaced) recreate(hosts.owner);
                                        } catch (Exception failure) {
                                            throw new CompletionException(failure);
                                        }
                                    });
            assertTrue(await(hosts.destroy()));
            assertEquals(1, hosts.sends.get());
        }
    }

    @Test
    void readyUntilTheDeadlineEndsWithTheDeadlineResult() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofSeconds(1));
        try (var hosts = new Hosts(options)) {
            hosts.send = () -> CompletableFuture.completedFuture(null);
            assertFailure(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, hosts.destroy());
            assertEquals(1, hosts.sends.get());
            assertTrue(hosts.record().steadyReady());
        }
    }

    @Test
    void deadlineThatPassesDuringTheLeaseReadSendsNoCommand() throws Exception {
        var timeout = Duration.ofSeconds(1);
        var options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(timeout);
        try (var hosts = new Hosts(options)) {
            var leaseRead = new CompletableFuture<Void>();
            hosts.callerView.leaseHeldOf = hosts.record().ownerId();
            hosts.callerView.leaseRead = leaseRead;
            var destroy = hosts.destroy();
            // The call took its deadline before it returned.
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (System.currentTimeMillis() < deadline) LockSupport.parkUntil(deadline);
            leaseRead.complete(null);

            assertFailure(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, destroy);
            assertEquals(0, hosts.sends.get());
            assertTrue(hosts.record().steadyReady());
        }
    }

    /** A record that names this node, but that an earlier lifecycle of the node left behind. */
    @Test
    void ownNodeWithoutTheActorFollowsTheSameTable() throws Exception {
        try (var hosts = new Hosts()) {
            var ready = hosts.record();
            hosts.delete = new CompletableFuture<>();
            assertTrue(await(hosts.owner.actorManager().destroy(hosts.actor)));
            await(hosts.deleteReached);
            var closing = hosts.record();
            hosts.delete.complete(null);
            await(hosts.teardown());

            hosts.ownerView.authority = read -> closing;
            assertTrue(await(hosts.owner.actorManager().destroy(hosts.actor)));
            assertEquals(1, hosts.ownerView.releases.get());

            hosts.ownerView.authority = read -> ready;
            hosts.ownerView.leaseMissingOf = ready.ownerId();
            assertFailure(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    hosts.owner.actorManager().destroy(hosts.actor));
            assertEquals(1, hosts.ownerView.releases.get(), "destroy does not release Ready");
        }
    }

    private static void assertFailure(
            ZLinkFrameworkErrorKind kind, CompletionStage<Boolean> destroy) {
        var failure = assertThrows(ExecutionException.class, () -> await(destroy));
        assertEquals(kind, frameworkFailure(failure).kind());
    }

    private static ZLinkAuthoritySnapshot sealed(ZLinkAuthoritySnapshot ready) {
        return new ZLinkAuthoritySnapshot(
                ready.storeVersion(),
                ready.payload(),
                ready.objectGeneration(),
                ready.authorityOwnerGeneration(),
                ready.ownerId(),
                ready.ownerLeaseGeneration(),
                ready.allocation(),
                ready.pendingCreation(),
                ready.storeNow(),
                ready.relocation(),
                1,
                ready.decodedAuthority());
    }

    /** The owner node of one Actor and a node that calls destroy. */
    private static final class Hosts implements AutoCloseable {
        final ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        final ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(locations);
        final CompletableFuture<Void> deleteReached = new CompletableFuture<>();
        final AtomicInteger sends = new AtomicInteger();
        final View ownerView = new View(holdDelete(repository));
        final View callerView = new View(repository);
        final ZLinkFrameworkRuntime owner;
        final ZLinkFrameworkRuntime caller;
        final ActorRef actor;
        volatile CompletableFuture<Void> delete = CompletableFuture.completedFuture(null);
        // Runs instead of sending command 27 when it is set.
        volatile Supplier<CompletionStage<Void>> send;

        Hosts() throws Exception {
            this(new DefaultZLinkFrameworkOptions());
        }

        Hosts(DefaultZLinkFrameworkOptions callerOptions) throws Exception {
            owner =
                    ZLinkActorDestroyContractTest.start(
                            locations,
                            "destroy-owner",
                            null,
                            ownerView.construction(),
                            new ZLinkJavaBackendAdapterFactory(),
                            new DefaultZLinkFrameworkOptions());
            ZLinkFrameworkRuntime started = null;
            try {
                actor = ZLinkActorDestroyContractTest.create(owner);
                started =
                        ZLinkActorDestroyContractTest.start(
                                locations,
                                "destroy-caller",
                                owner.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint(),
                                callerView.construction(),
                                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                                        new ZLinkJavaBackendAdapterFactory(), this::observeSends),
                                callerOptions);
                ZLinkActorDestroyContractTest.awaitAdmittedPeers(owner, started);
            } catch (Exception | Error failure) {
                if (started != null) started.close();
                owner.close();
                throw failure;
            }
            caller = started;
        }

        CompletionStage<Boolean> destroy() {
            return caller.actorManager().destroy(actor);
        }

        CompletionStage<Void> teardown() {
            return ZLinkActorRuntimeTestAccess.awaitTeardown(
                    ZLinkFrameworkRuntimeTestAccess.actors(owner), ACTOR_ID);
        }

        /** Destroys the Actor on its owner and waits until its record is gone. */
        void endActor() throws Exception {
            assertTrue(await(owner.actorManager().destroy(actor)));
            await(teardown());
            assertInstanceOf(ZLinkAuthorityMissing.class, await(repository.read(KEY, () -> false)));
        }

        ZLinkAuthoritySnapshot record() throws Exception {
            return assertInstanceOf(
                    ZLinkAuthoritySnapshot.class, await(repository.read(KEY, () -> false)));
        }

        private ZLinkLocationRepository holdDelete(ZLinkLocationRepository store) {
            return intercept(
                    store,
                    "compareExchange",
                    args -> {
                        if (!KEY.equals(args[0])
                                || !(args[2] instanceof ZLinkAuthorityDelete mutation)) return null;
                        deleteReached.complete(null);
                        return delete.thenCompose(
                                ignored ->
                                        store.compareExchange(
                                                KEY,
                                                (ZLinkAuthorityExpectation) args[1],
                                                mutation,
                                                (ZLinkStoreCancellation) args[3]));
                    });
        }

        private ZLinkInternalMeshNode observeSends(ZLinkInternalMeshNode node) {
            var type = ZLinkInternalMeshNode.class;
            return type.cast(
                    Proxy.newProxyInstance(
                            type.getClassLoader(),
                            new Class<?>[] {type},
                            (proxy, method, args) -> {
                                if (method.getName().equals("sendActorDestroy")) {
                                    sends.incrementAndGet();
                                    var substitute = send;
                                    if (substitute != null) return substitute.get();
                                }
                                try {
                                    return method.invoke(node, args);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            }));
        }

        @Override
        public void close() {
            delete.complete(null);
            callerView.leaseRead.complete(null);
            try (owner;
                    caller) {
                // The caller closes before the owner.
            }
        }
    }

    /** What one node reads of the Actor from the shared Location Store. */
    private static final class View {
        final AtomicInteger releases = new AtomicInteger();
        volatile UnaryOperator<ZLinkAuthorityReadResult> authority = read -> read;
        volatile String leaseMissingOf;
        // Reads of this owner's lease end after leaseRead.
        volatile String leaseHeldOf;
        volatile CompletableFuture<Void> leaseRead = CompletableFuture.completedFuture(null);
        private final ZLinkLocationRepository repository;

        View(ZLinkLocationRepository store) {
            var reads =
                    intercept(
                            store,
                            "read",
                            args ->
                                    KEY.equals(args[0])
                                            ? store.read(KEY, (ZLinkStoreCancellation) args[1])
                                                    .thenApply(read -> authority.apply(read))
                                            : null);
            var leases =
                    intercept(
                            reads,
                            "readOwnerLease",
                            args -> {
                                if (args[0].equals(leaseMissingOf)) {
                                    return CompletableFuture.completedFuture(
                                            new ZLinkOwnerLeaseMissing());
                                }
                                return args[0].equals(leaseHeldOf)
                                        ? leaseRead.thenCompose(
                                                ignored -> store.readOwnerLease((String) args[0]))
                                        : null;
                            });
            repository =
                    intercept(
                            leases,
                            "releaseEndedReservation",
                            args -> {
                                if (KEY.equals(args[0])) releases.incrementAndGet();
                                return null;
                            });
        }

        ZLinkFrameworkRuntimeTestAccess.Construction construction() {
            return new ZLinkFrameworkRuntimeTestAccess.Construction()
                    .locationStores(ZLinkRegisteredLocationStores.fromUnified(repository));
        }
    }
}
