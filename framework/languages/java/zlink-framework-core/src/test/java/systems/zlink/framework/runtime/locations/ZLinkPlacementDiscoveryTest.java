package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.*;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.lang.reflect.Proxy;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

final class ZLinkPlacementDiscoveryTest {
    @RepeatTest(20)
    void sharedDiscoveryTransitions() throws Exception {
        var fixture =
                new ObjectMapper()
                        .readTree(
                                ZLinkWireFiles.conformance("route-mesh-placement-v1.json")
                                        .toFile());
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            for (var scenario : fixture.get("discoveryTransitions")) {
                var initial = scenario.get("initial").asText();
                var update = scenario.get("update").asText(null);
                var result = scenario.get("result").asText();
                try (var runtime = new Fixture(kind)) {
                    runtime.deleted = initial.equals("empty");
                    runtime.weight = initial.equals("zeroWeight") ? 0 : 100;
                    runtime.refresh();
                    int discoveryScans = runtime.lists.get();
                    if (result.equals("deadlineExceeded")) {
                        assertPlacementDeadlineStopsDiscovery(
                                runtime, discoveryScans + scenario.get("requestScans").asInt());
                        continue;
                    }
                    var selected =
                            runtime.resolver
                                    .selectPlacement(
                                            "mesh",
                                            kind,
                                            initial.equals("incompatible") ? "other" : "type",
                                            runtime.source,
                                            Set.of(),
                                            null)
                                    .toCompletableFuture();
                    if (initial.equals("preparing")) {
                        assertFalse(selected.isDone());
                        assertEquals(discoveryScans, runtime.lists.get());
                        if (update != null) {
                            switch (update) {
                                case "serving" ->
                                        runtime.state = ZLinkFrameworkRuntimeState.SERVING;
                                case "empty" -> runtime.deleted = true;
                                case "expiredLease" -> runtime.live = false;
                                case "zeroWeight" -> runtime.weight = 0;
                                default -> fail(update);
                            }
                            runtime.refresh();
                            discoveryScans++;
                        }
                    }
                    if (result.equals("placed")) assertEquals(runtime.rid, selected.join().rid());
                    else {
                        if (result.equals("unavailable")) assertTrue(selected.isDone(), initial);
                        assertFailure(selected, ZLinkFrameworkErrorKind.UNAVAILABLE);
                    }
                    assertEquals(
                            discoveryScans + scenario.get("requestScans").asInt(),
                            runtime.lists.get());
                }
            }
        }
    }

    @Test
    void theFirstRequestExcludesOnlyTheRefusingRunAcrossDiscoveryRefresh() {
        try (var fixture = new Fixture(ZLinkPlacementObjectKind.INSTANCE_SPOT)) {
            fixture.state = ZLinkFrameworkRuntimeState.SERVING;
            fixture.refresh();
            var first = fixture.descriptor();
            var excluded = Set.of(ZLinkPlacementTarget.of(first));
            fixture.revision++;
            var sameRun = fixture.descriptor();
            fixture.rid = RoutingId.from("next");
            var next = fixture.descriptor();
            fixture.heldPage =
                    CompletableFuture.completedFuture(
                            new ZLinkLocationPage<>(List.of(sameRun, next), null));

            var selected =
                    fixture.resolver
                            .selectInstancePlacement(
                                    "mesh",
                                    "type",
                                    Set.of(first.rid(), next.rid()),
                                    Optional.empty(),
                                    null,
                                    excluded)
                            .toCompletableFuture()
                            .join();

            assertEquals(next.rid(), selected.descriptor().rid());
            assertEquals(2, fixture.lists.get());
        }
    }

    @RepeatedTest(40)
    void placementRefreshesOnlyAnObservationWithoutEligibleCandidates() {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            try (var fixture = new Fixture(kind)) {
                fixture.state = ZLinkFrameworkRuntimeState.DRAINING;
                fixture.refresh();
                fixture.rid = RoutingId.from("replacement");
                fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                fixture.weight = 100;
                assertEquals(fixture.rid, fixture.select().join().rid());
                assertEquals(2, fixture.lists.get());
                assertEquals(fixture.rid, fixture.select().join().rid());
                assertEquals(2, fixture.lists.get());
            }
        }
        try (var fixture = new Fixture(ZLinkPlacementObjectKind.INSTANCE_SPOT)) {
            fixture.state = ZLinkFrameworkRuntimeState.DRAINING;
            fixture.refresh();
            fixture.rid = RoutingId.from("replacement");
            fixture.state = ZLinkFrameworkRuntimeState.SERVING;
            for (String type : Arrays.asList("type", null)) {
                var selected =
                        fixture.resolver
                                .selectInstancePlacement(
                                        "mesh",
                                        type,
                                        Set.of(fixture.rid),
                                        java.util.Optional.empty(),
                                        null)
                                .toCompletableFuture()
                                .join();
                assertEquals(fixture.rid, selected.descriptor().rid());
                assertEquals("type", selected.stableType());
                assertEquals(2, fixture.lists.get());
            }
        }
    }

    @RepeatTest(40)
    void placementRefreshStopsAtCallerDeadline() throws Exception {
        try (var fixture = new Fixture(ZLinkPlacementObjectKind.USER_SPOT)) {
            fixture.deleted = true;
            fixture.refresh();
            var page = new CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>();
            fixture.heldPage = page;

            assertPlacementDeadline(
                    fixture,
                    2,
                    () -> {
                        fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                        page.complete(new ZLinkLocationPage<>(List.of(fixture.descriptor()), null));
                        assertFailure(fixture.select(), ZLinkFrameworkErrorKind.UNAVAILABLE);
                        assertEquals(3, fixture.lists.get());
                    });
        }
    }

    @RepeatTest(20)
    void resolverDoesNotFinishAtItsEarlierPlacementDeadline() throws Exception {
        var clock = new AtomicLong();
        var timeout =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, "operation deadline exceeded");
        try (var fixture = new Fixture(ZLinkPlacementObjectKind.USER_SPOT);
                var registry =
                        new ZLinkServiceOperationRegistry(
                                new IllegalStateException("closed"), () -> timeout, clock::get)) {
            var operation =
                    ZLinkServiceOperationRegistry.<ZLinkMeshNodeDescriptor>prepareOperation(
                            UUID.randomUUID());
            var started = new CompletableFuture<CompletableFuture<ZLinkMeshNodeDescriptor>>();
            var caller =
                    registry.submit(
                            operation,
                            Duration.ofMillis(100),
                            () -> {
                                var selected = fixture.select(operation.completion());
                                started.complete(selected);
                                return selected;
                            },
                            ignored -> {});
            var selected = started.get(5, TimeUnit.SECONDS);

            // The former resolver deadline falls before the operation deadline.
            clock.set(Duration.ofMillis(25).toNanos());
            assertEquals(Duration.ofMillis(75), registry.remainingTimeout(operation.id()));
            assertFalse(selected.isDone());
            assertFalse(caller.isDone());

            clock.set(Duration.ofMillis(100).toNanos());
            assertSame(
                    timeout,
                    assertThrows(ExecutionException.class, () -> caller.get(5, TimeUnit.SECONDS))
                            .getCause());
        }
    }

    @RepeatedTest(20)
    void registryDeadlineStopsDiscoveryReselection() throws Exception {
        var clock = new AtomicLong();
        var timeout =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, "operation deadline exceeded");
        try (var fixture = new Fixture(ZLinkPlacementObjectKind.USER_SPOT);
                var registry =
                        new ZLinkServiceOperationRegistry(
                                new IllegalStateException("closed"), () -> timeout, clock::get)) {
            fixture.refresh();
            var operation =
                    ZLinkServiceOperationRegistry.<ZLinkMeshNodeDescriptor>prepareOperation(
                            UUID.randomUUID());
            var started = new CompletableFuture<CompletableFuture<ZLinkMeshNodeDescriptor>>();
            var caller =
                    registry.submit(
                            operation,
                            Duration.ofMillis(10),
                            () -> {
                                var selected = fixture.select(operation.completion());
                                started.complete(selected);
                                return selected;
                            },
                            ignored -> {});
            var selected = started.get(5, TimeUnit.SECONDS);
            assertFalse(caller.isDone());

            clock.set(Duration.ofMillis(10).toNanos());
            assertSame(
                    timeout,
                    assertThrows(ExecutionException.class, () -> caller.get(5, TimeUnit.SECONDS))
                            .getCause());

            fixture.refresh();
            fixture.deleted = true;
            fixture.refresh();
            // selected is a dependent of operation.completion(): the completion turn publishes
            // its result after caller.get has observed the deadline, so wait for it here.
            assertAll(
                    () ->
                            assertThrows(
                                    ExecutionException.class,
                                    () -> selected.get(5, TimeUnit.SECONDS),
                                    "placement kept waiting"),
                    () -> assertEquals(3, fixture.lists.get(), "terminal request started a scan"));
        }
    }

    @RepeatedTest(40)
    void unobservedMeshWaitsForFirstDiscoveryPublication() {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            for (boolean localPublication : List.of(false, true)) {
                try (var fixture = new Fixture(kind)) {
                    var selected = fixture.select();
                    assertFalse(
                            selected.isDone(), "unobserved mesh must wait for first publication");
                    assertEquals(0, fixture.lists.get());
                    assertEquals(0, fixture.leaseReads.get());
                    fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                    if (localPublication) {
                        fixture.resolver
                                .observePublishedMeshNode(fixture.descriptor())
                                .toCompletableFuture()
                                .join();
                    } else fixture.refresh();
                    assertEquals(fixture.rid, selected.join().rid());
                    assertEquals(localPublication ? 0 : 1, fixture.lists.get());
                    assertEquals(1, fixture.leaseReads.get());
                }
            }
        }
    }

    @RepeatedTest(40)
    void firstScanAlreadyInFlightPublishesToWaitingRequest() {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            try (var fixture = new Fixture(kind)) {
                fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                var page = new CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>();
                fixture.heldPage = page;
                var scan =
                        fixture.resolver.listPeers(ZLinkAutoConnectType.ROUTE_MESH, "mesh", null);
                var selected = fixture.select();
                assertFalse(selected.isDone());
                page.complete(new ZLinkLocationPage<>(List.of(fixture.descriptor()), null));
                scan.toCompletableFuture().join();
                assertEquals(fixture.rid, selected.join().rid());
                assertEquals(1, fixture.lists.get());
            }
        }
    }

    @RepeatedTest(40)
    void firstEmptyObservationIsImmediatelyUnavailable() {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            try (var fixture = new Fixture(kind)) {
                fixture.deleted = true;
                fixture.refresh();
                var selected = fixture.select();
                assertTrue(selected.isDone(), "observed empty snapshot must not wait");
                assertFailure(selected, ZLinkFrameworkErrorKind.UNAVAILABLE);
                assertEquals(2, fixture.lists.get());
                assertEquals(0, fixture.leaseReads.get());
            }
        }
    }

    @RepeatTest(40)
    void unobservedMeshPreservesCallerDeadlineAndShutdown() throws Exception {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            try (var fixture = new Fixture(kind)) {
                assertPlacementDeadline(fixture, 0, () -> {});
                assertEquals(0, fixture.leaseReads.get());
                var waiting = fixture.select();
                assertFalse(waiting.isDone());
                fixture.resolver.close();
                assertTrue(waiting.isCompletedExceptionally());
            }
        }
    }

    @RepeatedTest(40)
    void unavailableSourceStatusDoesNotThrowSynchronously() {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            try (var fixture = new Fixture(kind)) {
                fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                fixture.refresh();
                fixture.beforeStatus =
                        () -> {
                            throw new IllegalStateException("source closing");
                        };
                var selected = assertDoesNotThrow(() -> fixture.select());
                assertFalse(selected.isDone());
                fixture.refresh();
                assertEquals(fixture.rid, selected.join().rid());
            }
        }
    }

    @RepeatedTest(40)
    void sharedDiscoveryWaitsWithoutRequestReadsWhileTargetsArePreparing() {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            for (String transition : List.of("serving", "deleted", "zero", "full", "lease")) {
                try (var fixture = new Fixture(kind)) {
                    fixture.refresh();
                    var requests = new ArrayList<CompletableFuture<ZLinkMeshNodeDescriptor>>();
                    for (int i = 0; i < 13; i++) requests.add(fixture.select());
                    requests.forEach(
                            request -> assertFalse(request.isDone(), "Preparing must wait"));
                    assertEquals(1, fixture.lists.get());
                    assertEquals(1, fixture.leaseReads.get());
                    switch (transition) {
                        case "serving" -> fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                        case "deleted" -> fixture.deleted = true;
                        case "zero" -> fixture.weight = 0;
                        case "full" -> fixture.full = true;
                        case "lease" -> fixture.live = false;
                    }
                    fixture.refresh();
                    requests.forEach(
                            request -> {
                                assertTrue(
                                        request.isDone(),
                                        "refresh must decide immediately: " + transition);
                                if (transition.equals("serving"))
                                    assertEquals(fixture.rid, request.join().rid());
                                else assertFailure(request, ZLinkFrameworkErrorKind.UNAVAILABLE);
                            });
                    assertEquals(
                            transition.equals("serving") ? 2 : 2 + requests.size(),
                            fixture.lists.get());
                    assertEquals(
                            transition.equals("deleted")
                                    ? 1
                                    : transition.equals("lease") ? 2 + requests.size() : 2,
                            fixture.leaseReads.get());
                }
            }
        }
    }

    @RepeatTest(40)
    void emptyZeroUnknownAndFullAreTerminalWhilePreparingWaitsForCallerDeadline() throws Exception {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            for (String input :
                    List.of(
                            "empty",
                            "zero",
                            "unknown",
                            "full",
                            "excluded",
                            "expired",
                            "deadline")) {
                try (var fixture = new Fixture(kind)) {
                    switch (input) {
                        case "empty" -> fixture.deleted = true;
                        case "zero" -> fixture.weight = 0;
                        case "full" -> fixture.full = true;
                    }
                    fixture.refresh();
                    if (input.equals("expired")) {
                        fixture.live = false;
                        fixture.nanos.addAndGet(Duration.ofSeconds(31).toNanos());
                    }
                    if (input.equals("deadline")) {
                        assertPlacementDeadlineStopsDiscovery(fixture, 1);
                        assertEquals(1, fixture.leaseReads.get());
                        continue;
                    }
                    var selected =
                            fixture.resolver
                                    .selectPlacement(
                                            "mesh",
                                            kind,
                                            input.equals("unknown") ? "unknown" : "type",
                                            fixture.source,
                                            input.equals("excluded")
                                                    ? Set.of(
                                                            new ZLinkPlacementTarget(
                                                                    "mesh", fixture.rid, 1L))
                                                    : Set.of(),
                                            null)
                                    .toCompletableFuture();
                    assertTrue(selected.isDone(), input);
                    assertFailure(selected, ZLinkFrameworkErrorKind.UNAVAILABLE);
                    assertEquals(2, fixture.lists.get());
                    assertEquals(
                            input.equals("empty") ? 0 : input.equals("expired") ? 2 : 1,
                            fixture.leaseReads.get());
                }
            }
        }
    }

    @RepeatedTest(40)
    void refreshSubscriptionBoundaryCancellationAndCloseDoNotLoseOrReviveRequests() {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            try (var fixture = new Fixture(kind)) {
                fixture.refresh();
                var first = fixture.select();
                var cancelled = fixture.select();
                cancelled.cancel(false);
                var second = fixture.select();
                fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                fixture.refresh();
                assertEquals(fixture.rid, first.join().rid());
                assertEquals(fixture.rid, second.join().rid());
                assertTrue(cancelled.isCancelled());
                assertEquals(fixture.rid, fixture.select().join().rid());
                fixture.state = ZLinkFrameworkRuntimeState.PREPARING;
                fixture.refresh();
                var waiting = fixture.select();
                fixture.resolver.close();
                assertTrue(waiting.isCompletedExceptionally());
                fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                int scansAtClose = fixture.lists.get();
                assertThrows(CancellationException.class, fixture::refresh);
                assertEquals(scansAtClose, fixture.lists.get());
                assertTrue(fixture.select().isCompletedExceptionally());
            }
            try (var fixture = new Fixture(kind)) {
                fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                fixture.refresh();
                fixture.beforeStatus =
                        () -> {
                            fixture.deleted = true;
                            fixture.refresh();
                        };
                assertFailure(fixture.select(), ZLinkFrameworkErrorKind.UNAVAILABLE);
                assertEquals(3, fixture.lists.get());
            }
        }
    }

    @RepeatedTest(40)
    void confirmedLocalPublicationFencesOlderDiscoveryAndPublicationResults() {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            try (var fixture = new Fixture(kind)) {
                fixture.refresh();
                var pending = fixture.select();
                var old = fixture.descriptor();
                var heldPage = new CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>();
                fixture.heldPage = heldPage;
                var read =
                        fixture.resolver
                                .listPeers(ZLinkAutoConnectType.ROUTE_MESH, "mesh", null)
                                .toCompletableFuture();
                fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                fixture.revision = 2;
                fixture.resolver
                        .observePublishedMeshNode(fixture.descriptor())
                        .toCompletableFuture()
                        .join();
                assertEquals(fixture.rid, pending.join().rid());
                fixture.resolver.observePublishedMeshNode(old).toCompletableFuture().join();
                heldPage.complete(new ZLinkLocationPage<>(List.of(old), null));
                read.join();
                assertEquals(fixture.rid, fixture.select().join().rid());
                fixture.weight = 0;
                fixture.revision = 3;
                fixture.resolver
                        .observePublishedMeshNode(fixture.descriptor())
                        .toCompletableFuture()
                        .join();
                assertFailure(fixture.select(), ZLinkFrameworkErrorKind.UNAVAILABLE);
                assertEquals(3, fixture.lists.get());
            }
        }
    }

    @RepeatedTest(40)
    void exhaustedCapacityCanBecomeAvailableOnTheStoreRefresh() {
        for (var kind :
                List.of(ZLinkPlacementObjectKind.ACTOR, ZLinkPlacementObjectKind.USER_SPOT)) {
            try (var fixture = new Fixture(kind)) {
                fixture.state = ZLinkFrameworkRuntimeState.SERVING;
                fixture.full = true;
                fixture.refresh();
                fixture.full = false;
                assertEquals(fixture.rid, fixture.select().join().rid());
                assertEquals(2, fixture.lists.get());
                assertEquals(fixture.rid, fixture.select().join().rid());
                assertEquals(2, fixture.lists.get());
            }
        }
    }

    private static void assertPlacementDeadlineStopsDiscovery(Fixture fixture, int expectedScans)
            throws Exception {
        assertPlacementDeadline(
                fixture,
                expectedScans,
                () -> {
                    fixture.deleted = true;
                    fixture.refresh();
                    assertEquals(
                            expectedScans + 1,
                            fixture.lists.get(),
                            "only the explicit discovery update may scan after the deadline");
                });
    }

    private static void assertPlacementDeadline(
            Fixture fixture, int expectedScans, Runnable afterDeadline) throws Exception {
        var clock = new AtomicLong();
        var timeout = Duration.ofMillis(100);
        try (var registry =
                new ZLinkServiceOperationRegistry(
                        new IllegalStateException("closed"),
                        () ->
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                        "placement timed out"),
                        clock::get)) {
            var operation =
                    ZLinkServiceOperationRegistry.<ZLinkMeshNodeDescriptor>prepareOperation(
                            UUID.randomUUID());
            var started = new CompletableFuture<CompletableFuture<ZLinkMeshNodeDescriptor>>();
            var caller =
                    registry.submit(
                            operation,
                            timeout,
                            () -> {
                                var selected = fixture.select(operation.completion());
                                started.complete(selected);
                                return selected;
                            },
                            ignored -> {});
            var selected = started.get(5, TimeUnit.SECONDS);
            assertFalse(selected.isDone());
            assertFalse(caller.isDone());
            assertEquals(expectedScans, fixture.lists.get());

            clock.set(timeout.toNanos());
            var failure =
                    assertThrows(ExecutionException.class, () -> caller.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(expectedScans, fixture.lists.get(), "scans at caller deadline");

            afterDeadline.run();
        }
    }

    private static void assertFailure(CompletableFuture<?> request, ZLinkFrameworkErrorKind kind) {
        var error = assertThrows(CompletionException.class, request::join);
        assertEquals(
                kind, assertInstanceOf(ZLinkFrameworkException.class, error.getCause()).kind());
    }

    static final class Fixture implements AutoCloseable {
        final ZLinkPlacementObjectKind kind;
        RoutingId rid = RoutingId.from("local");
        ZLinkLocationOwnerToken ownerToken = new ZLinkLocationOwnerToken("owner", 1);
        final AtomicInteger lists = new AtomicInteger();
        final AtomicInteger leaseReads = new AtomicInteger();
        final AtomicLong nanos = new AtomicLong();
        ZLinkFrameworkRuntimeState state = ZLinkFrameworkRuntimeState.PREPARING;
        int weight = 100;
        long revision = 1;
        CompletableFuture<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> heldPage;
        boolean live = true;
        boolean full;
        boolean deleted;
        Runnable beforeStatus = () -> {};
        final ZLinkStoreLocationResolvers resolver;
        final ZLinkInternalMeshNode source;

        Fixture(ZLinkPlacementObjectKind kind) {
            this.kind = kind;
            var store =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "listMeshNodes" -> {
                                                    lists.incrementAndGet();
                                                    if (heldPage != null) {
                                                        var page = heldPage;
                                                        heldPage = null;
                                                        yield page;
                                                    }
                                                    yield CompletableFuture.completedFuture(
                                                            new ZLinkLocationPage<>(
                                                                    deleted
                                                                            ? List.of()
                                                                            : List.of(descriptor()),
                                                                    null));
                                                }
                                                case "readOwnerLease" -> {
                                                    leaseReads.incrementAndGet();
                                                    yield CompletableFuture.completedFuture(
                                                            live
                                                                    ? new ZLinkOwnerLeaseFound(
                                                                            ownerToken,
                                                                            Instant.EPOCH
                                                                                    .plusSeconds(
                                                                                            30),
                                                                            Instant.EPOCH)
                                                                    : new ZLinkOwnerLeaseMissing());
                                                }
                                                default ->
                                                        throw new AssertionError(
                                                                "unexpected Store call "
                                                                        + method.getName());
                                            });
            resolver =
                    new ZLinkStoreLocationResolvers(
                            ZLinkRegisteredLocationStores.fromUnified(store),
                            new ZLinkLiveLocationRows(
                                    new ZLinkOwnerLeaseTracker(
                                            store, Duration.ofNanos(1), nanos::get),
                                    Duration.ofSeconds(1)));
            source =
                    (ZLinkInternalMeshNode)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkInternalMeshNode.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "status" -> {
                                                    var action = beforeStatus;
                                                    beforeStatus = () -> {};
                                                    action.run();
                                                    yield new MeshNodeStatus(
                                                            MeshNodeState.READY,
                                                            rid,
                                                            "mesh",
                                                            "tcp://127.0.0.1:1",
                                                            1,
                                                            1,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0);
                                                }
                                                case "peers" -> List.of();
                                                default ->
                                                        throw new AssertionError(
                                                                "unexpected mesh call "
                                                                        + method.getName());
                                            });
        }

        ZLinkMeshNodeDescriptor descriptor() {
            var usage = new ZLinkCapacityUsage(full ? 1 : 0, 0, 1);
            return new ZLinkMeshNodeDescriptor(
                    "mesh",
                    rid,
                    1,
                    revision,
                    "tcp://127.0.0.1:1",
                    Map.of(),
                    1,
                    List.of(
                            new ZLinkObjectCapability(
                                    kind,
                                    "type",
                                    ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                    true,
                                    0,
                                    kind == ZLinkPlacementObjectKind.ACTOR)),
                    ZLinkMeshNodeObjectRole.SERVER,
                    Optional.of("entry"),
                    weight,
                    new ZLinkPlacementCapacity(
                            usage,
                            usage,
                            kind == ZLinkPlacementObjectKind.ACTOR
                                    ? List.of()
                                    : List.of(new ZLinkSpotTypeCapacity(kind, "type", usage))),
                    new ZLinkActivationConcurrency(0, 1),
                    Optional.empty(),
                    state,
                    "security",
                    ownerToken.ownerId(),
                    ownerToken.leaseGeneration(),
                    Instant.EPOCH);
        }

        void refresh() {
            nanos.incrementAndGet();
            resolver.listPeers(ZLinkAutoConnectType.ROUTE_MESH, "mesh", null)
                    .toCompletableFuture()
                    .join();
        }

        CompletableFuture<ZLinkMeshNodeDescriptor> select() {
            return select(null);
        }

        CompletableFuture<ZLinkMeshNodeDescriptor> select(CompletableFuture<?> terminal) {
            return resolver.selectPlacement("mesh", kind, "type", source, Set.of(), terminal)
                    .toCompletableFuture();
        }

        public void close() {
            resolver.close();
        }
    }
}
