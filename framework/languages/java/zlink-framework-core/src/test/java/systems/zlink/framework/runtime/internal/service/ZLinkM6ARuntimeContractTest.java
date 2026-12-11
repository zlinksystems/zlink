package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

final class ZLinkM6ARuntimeContractTest {
    @org.junit.jupiter.api.RepeatedTest(100)
    void requestSelectionUsesThePreparedCandidatesUntilTopologyChanges() {
        var topology =
                new ZLinkServiceTopologyRegistry(descriptor("mesh", "local", 1, 1, List.of(), 100));
        var changes = new java.util.concurrent.atomic.AtomicInteger();
        topology.observeChanges(changes::incrementAndGet);
        topology.admit(
                descriptor(
                        "mesh",
                        "first",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 1)),
                        100),
                "first-route",
                ServiceWireConstants.COMMAND_ADMIT);
        int prepared = changes.get();
        for (int request = 0; request < 10; request++) {
            assertEquals(
                    RoutingId.from("first"),
                    topology.selectReadyChannel("orders")
                            .orElseThrow()
                            .descriptor()
                            .nodeRoutingId());
        }
        assertEquals(prepared, changes.get(), "selection does not rebuild topology plans");
        assertTrue(topology.disconnect(RoutingId.from("first"), "first-route"));
        topology.admit(
                descriptor(
                        "mesh",
                        "second",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 1)),
                        100),
                "second-route",
                ServiceWireConstants.COMMAND_ADMIT);
        assertEquals(
                RoutingId.from("second"),
                topology.selectReadyChannel("orders").orElseThrow().descriptor().nodeRoutingId());
        assertTrue(changes.get() > prepared);
    }

    @Test
    void topologySelectionUsesCurrentMembershipAfterTheReadinessCallback() {
        var topology =
                new ZLinkServiceTopologyRegistry(descriptor("mesh", "local", 1, 1, List.of(), 100));
        topology.admit(
                descriptor(
                        "mesh",
                        "peer",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 1)),
                        100),
                "pipe",
                ServiceWireConstants.COMMAND_HELLO);
        assertTrue(
                topology.selectChannel(
                                "orders",
                                peer -> {
                                    assertTrue(
                                            topology.disconnect(
                                                    peer.descriptor().nodeRoutingId(),
                                                    peer.connectionId()));
                                    return true;
                                })
                        .isEmpty());
        assertTrue(topology.peers().isEmpty());
    }

    @Test
    void topologyCallbacksRunOutsideItsStateOwner() {
        var topology =
                new ZLinkServiceTopologyRegistry(descriptor("mesh", "local", 1, 1, List.of(), 100));
        topology.selectReadyChannel(
                "orders",
                (channel, failure) -> {
                    assertFalse(Thread.holdsLock(topology));
                    Assertions.assertNull(
                            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane
                                    .current());
                    assertEquals(
                            topology.localDescriptor().nodeRoutingId(), RoutingId.from("local"));
                });
        topology.admit(
                descriptor(
                        "mesh",
                        "peer",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 1)),
                        100),
                "pipe",
                ServiceWireConstants.COMMAND_HELLO);
        topology.selectChannel(
                "orders",
                peer -> {
                    assertFalse(Thread.holdsLock(topology));
                    Assertions.assertNull(
                            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane
                                    .current());
                    return topology.peer(peer.descriptor().nodeRoutingId()).isPresent();
                });
    }

    @Test
    void descriptorUsesTheGeneratedV2AdmissionCapability() {
        assertEquals(
                ServiceWireValidator.CONSTANTS.requiredCapability,
                ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY);
        assertEquals("framework-service-v15", ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY);
    }

    @Test
    void topologyFencesStaleConnectionsAndSelectsOnlyServingPositiveWeight() {
        var topology =
                new ZLinkServiceTopologyRegistry(
                        descriptor(
                                "mesh",
                                "local",
                                1,
                                1,
                                List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                                100));
        var first =
                descriptor(
                        "mesh",
                        "peer-a",
                        9,
                        2,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 0)),
                        100);
        var updated =
                descriptor(
                        "mesh",
                        "peer-a",
                        9,
                        3,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 7)),
                        100);

        assertEquals(
                ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                topology.admit(first, "pipe-old", ServiceWireConstants.COMMAND_HELLO));
        assertTrue(topology.selectChannel("orders").isEmpty());
        assertFalse(topology.hasSelectableChannel("orders"));
        assertEquals(
                ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                topology.admit(updated, "pipe-current", ServiceWireConstants.COMMAND_UPDATE));
        assertEquals(
                RoutingId.from("peer-a"),
                topology.selectChannel("orders").orElseThrow().descriptor().nodeRoutingId());
        assertFalse(topology.disconnect(RoutingId.from("peer-a"), "pipe-old"));
        assertTrue(topology.peer(RoutingId.from("peer-a")).isPresent());
        assertTrue(topology.disconnect(RoutingId.from("peer-a"), "pipe-current"));
    }

    @Test
    void initialAdmissionRequiresExactEndpointSecurityAndLifecycle() {
        var peer = descriptor("mesh", "peer", 7, 1, List.of(), 100);

        assertTrue(
                ZLinkServiceAdmissionGuard.matchesExpectedRoute(
                        "inproc://peer", "default", 7, peer));
        assertFalse(
                ZLinkServiceAdmissionGuard.matchesExpectedRoute(
                        "inproc://other", "default", 7, peer));
        assertFalse(
                ZLinkServiceAdmissionGuard.matchesExpectedRoute(
                        "inproc://peer", "other-identity", 7, peer));
        assertFalse(
                ZLinkServiceAdmissionGuard.matchesExpectedRoute(
                        "inproc://peer", "default", 8, peer));
    }

    @Test
    void higherRevisionRejectsEveryImmutableDescriptorMutation() {
        var peer =
                descriptor(
                        "mesh",
                        "peer",
                        7,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                        100);

        for (String field :
                List.of(
                        "endpoint",
                        "securityIdentity",
                        "channelSet",
                        "objectRole",
                        "applicationVersion",
                        "protocolCapabilities",
                        "activeCapacityLimit",
                        "pendingCapacityLimit")) {
            var topology =
                    new ZLinkServiceTopologyRegistry(
                            descriptor("mesh", "local", 1, 1, List.of(), 100));
            assertEquals(
                    ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                    topology.admit(peer, "pipe", ServiceWireConstants.COMMAND_HELLO));
            assertEquals(
                    ZLinkServiceTopologyRegistry.AdmissionResult.INVALID_DESCRIPTOR,
                    topology.admit(
                            immutableMutation(peer, field),
                            "pipe",
                            ServiceWireConstants.COMMAND_UPDATE),
                    field);
            assertEquals(
                    peer, topology.peer(RoutingId.from("peer")).orElseThrow().descriptor(), field);
        }
    }

    @Test
    void admissionOnTheReplacementRouteReplacesThePeerAndTheOldRouteCannotRemoveIt() {
        // Core selects the one route of a RID (Core ROUTER §10.1). The
        // registry does not choose between pipes: an admission on the route
        // Core now selects replaces the entry, and a late close of the
        // replaced route cannot remove the replacement.
        RoutingId higher = RoutingId.from("z");
        var topology =
                new ZLinkServiceTopologyRegistry(descriptor("mesh", "a", 1, 1, List.of(), 100));
        var peer =
                descriptor(
                        "mesh",
                        "z",
                        9,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 1)),
                        100);

        assertEquals(
                ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                topology.admit(peer, "route-1", ServiceWireConstants.COMMAND_HELLO));
        assertEquals(
                ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                topology.admit(peer, "route-2", ServiceWireConstants.COMMAND_HELLO));
        assertEquals("route-2", topology.peer(higher).orElseThrow().connectionId());

        assertFalse(topology.disconnect(higher, "route-1"));
        assertEquals("route-2", topology.peer(higher).orElseThrow().connectionId());
        assertTrue(topology.disconnect(higher, "route-2"));
        assertTrue(topology.peer(higher).isEmpty());
    }

    @Test
    void commonWeightsUseExactRangeRatioRevisionAndCapacityEligibility() {
        assertEquals(10_000, new ZLinkServiceNodeDescriptor.Channel("maximum", 10_000).weight());
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new ZLinkServiceNodeDescriptor.Channel("negative", -1));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new ZLinkServiceNodeDescriptor.Channel("too-large", 10_001));

        var topology =
                new ZLinkServiceTopologyRegistry(descriptor("mesh", "local", 1, 1, List.of(), 100));
        topology.admit(
                descriptor(
                        "mesh",
                        "peer-a",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                        100),
                "pipe-a",
                ServiceWireConstants.COMMAND_HELLO);
        topology.admit(
                descriptor(
                        "mesh",
                        "peer-b",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 300)),
                        300),
                "pipe-b",
                ServiceWireConstants.COMMAND_HELLO);
        int selectedA = 0;
        int selectedB = 0;
        for (int index = 0; index < 400; index++) {
            String rid =
                    topology.selectChannel("orders")
                            .orElseThrow()
                            .descriptor()
                            .nodeRoutingId()
                            .toString();
            if ("peer-a".equals(rid)) {
                selectedA++;
            } else if ("peer-b".equals(rid)) {
                selectedB++;
            }
        }
        assertEquals(100, selectedA);
        assertEquals(300, selectedB);

        assertEquals(
                ZLinkServiceTopologyRegistry.AdmissionResult.STALE_DESCRIPTOR,
                topology.admit(
                        descriptor(
                                "mesh",
                                "peer-b",
                                1,
                                1,
                                List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 0)),
                                0),
                        "stale-pipe",
                        ServiceWireConstants.COMMAND_HELLO));
        assertEquals(
                ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                topology.admit(
                        descriptor(
                                "mesh",
                                "peer-b",
                                1,
                                2,
                                List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 0)),
                                0),
                        "current-pipe",
                        ServiceWireConstants.COMMAND_UPDATE));
        for (int index = 0; index < 16; index++) {
            assertEquals(
                    RoutingId.from("peer-a"),
                    topology.selectChannel("orders").orElseThrow().descriptor().nodeRoutingId());
        }

        var capacityTopology =
                new ZLinkServiceTopologyRegistry(descriptor("mesh", "local", 1, 1, List.of(), 100));
        capacityTopology.admit(
                descriptorWithCapacity("full", 10_000, 100, 10, 100, 10),
                "full-pipe",
                ServiceWireConstants.COMMAND_HELLO);
        capacityTopology.admit(
                descriptorWithCapacity("eligible", 1, 100, 0, 100, 0),
                "eligible-pipe",
                ServiceWireConstants.COMMAND_HELLO);
        assertEquals(
                RoutingId.from("eligible"),
                capacityTopology.selectPlacement().orElseThrow().descriptor().nodeRoutingId());
    }

    @Test
    void previousAckIsReceiveEvidenceAndDoesNotClearTheOutstandingProbe() {
        var liveness = new ZLinkServiceLivenessRegistry();
        RoutingId peer = RoutingId.from("peer");
        liveness.admit(peer, "pipe", 0);
        long probe = liveness.tick(Duration.ofSeconds(5).toNanos()).probes().getFirst().probeId();
        assertFalse(
                liveness.acknowledge(peer, "pipe", probe + 1, Duration.ofSeconds(14).toNanos()));
        assertTrue(liveness.tick(Duration.ofSeconds(15).toNanos()).timedOutNodes().isEmpty());
        assertEquals(
                probe,
                liveness.tick(Duration.ofSeconds(20).toNanos()).probes().getFirst().probeId());
        assertEquals(
                List.of(peer), liveness.tick(Duration.ofSeconds(29).toNanos()).timedOutNodes());
    }

    @Test
    void anyRecordOwnerMatchesSharedFourLanguageContract() throws java.io.IOException {
        var fixture = java.nio.file.Path.of("../../../test/fixtures/liveness-any-record.tsv");
        var rows =
                java.nio.file.Files.readAllLines(fixture).stream()
                        .filter(row -> !row.isEmpty() && !row.startsWith("#"))
                        .toList();
        assertEquals(9, rows.size());
        for (String row : rows) {
            String[] fields = row.split("\t");
            var owner = new ZLinkServiceLivenessRegistry();
            var peer = RoutingId.from("peer");
            var receipt = owner.admit(peer, "current", 0);
            owner.tick(Duration.ofSeconds(5).toNanos());
            if (fields[0].equals("retired_connection"))
                owner.admit(peer, "replacement", Duration.ofSeconds(6).toNanos());
            else if (fields[0].equals("other_connection"))
                receipt = owner.admit(RoutingId.from("other"), "other", 0);
            long received = Duration.ofMillis(Long.parseLong(fields[1])).toNanos();
            if (fields[0].equals("previous_ack"))
                assertFalse(owner.acknowledge(peer, "current", 2, received));
            else receipt.recordReceived(received);
            var tick = owner.tick(Duration.ofMillis(Long.parseLong(fields[2])).toNanos());
            assertFalse(tick.timedOutNodes().contains(peer), fields[0]);
            assertEquals(
                    Long.parseLong(fields[4]),
                    tick.probes().stream()
                            .filter(probe -> probe.nodeRoutingId().equals(peer))
                            .count(),
                    fields[0]);
            assertTrue(
                    owner.tick(Duration.ofMillis(Long.parseLong(fields[3])).toNanos())
                            .timedOutNodes()
                            .contains(peer),
                    fields[0]);
        }
    }

    @Test
    void livenessResendsOneProbeAndOnlyMatchingAckClearsItsId() {
        var liveness =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer");
        liveness.admit(peer, "pipe", 0);

        var first = liveness.tick(Duration.ofSeconds(5).toNanos());
        assertEquals(1, first.probes().size());
        long probe = first.probes().getFirst().probeId();
        var retry = liveness.tick(Duration.ofSeconds(10).toNanos());
        assertEquals(probe, retry.probes().getFirst().probeId());
        assertFalse(
                liveness.acknowledge(peer, "stale-pipe", probe, Duration.ofSeconds(11).toNanos()));
        assertFalse(
                liveness.acknowledge(peer, "pipe", probe + 1, Duration.ofSeconds(11).toNanos()));
        assertTrue(liveness.acknowledge(peer, "pipe", probe, Duration.ofSeconds(11).toNanos()));

        assertTrue(liveness.tick(Duration.ofSeconds(20).toNanos()).timedOutNodes().isEmpty());
        assertEquals(
                List.of(peer), liveness.tick(Duration.ofSeconds(26).toNanos()).timedOutNodes());
    }

    @Test
    void livenessResendsAtConfiguredIntervalUntilTheFirstAck() {
        Duration probeInterval = Duration.ofSeconds(2);
        var liveness = new ZLinkServiceLivenessRegistry(probeInterval, Duration.ofSeconds(6));
        RoutingId peer = RoutingId.from("peer-first-ack");
        liveness.admit(peer, "pipe", 0);

        var first = liveness.tick(0);
        assertEquals(1, first.probes().size());
        long probe = first.probes().getFirst().probeId();
        assertTrue(liveness.tick(probeInterval.toNanos() - 1).probes().isEmpty());
        var retry = liveness.tick(probeInterval.toNanos());
        assertEquals(probe, retry.probes().getFirst().probeId());

        long ackNanos = probeInterval.toNanos() + 1;
        assertTrue(liveness.acknowledge(peer, "pipe", probe, ackNanos));
        // Transport liveness §3: receive traffic does not move the probe schedule.
        assertTrue(liveness.tick(2 * probeInterval.toNanos() - 1).probes().isEmpty());
        assertEquals(1, liveness.tick(2 * probeInterval.toNanos()).probes().size());
    }

    @Test
    void livenessAdmissionImmediatelyMakesFirstProbeDue_PerTransportLivenessSection3() {
        var owner = new ZLinkServiceLivenessRegistry();
        owner.admit(RoutingId.from("initial-peer"), "initial-pair", 100);
        assertEquals(1, owner.tick(100).probes().size());
        assertTrue(owner.tick(100 + Duration.ofSeconds(5).toNanos() - 1).probes().isEmpty());
        assertEquals(1, owner.tick(100 + Duration.ofSeconds(5).toNanos()).probes().size());
    }

    @Test
    void livenessAckOnlyClearsOutstandingId_PerTransportLivenessSection5() {
        var liveness =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-ready");
        long now = 100;

        // 05-transport-liveness.ko.md:228 (§5): Ready is decided by the handshake, not ACK.
        liveness.admit(peer, "pipe", now);
        var probe = liveness.tick(now).probes().getFirst();
        assertTrue(liveness.acknowledgeProbe(peer, "pipe", probe.probeId()).isPresent());
        assertTrue(liveness.acknowledge(peer, "pipe", probe.probeId(), now + 1));
    }

    @Test
    void livenessAcceptsPeriodicAckWithoutOwningReady_PerTransportLivenessSection5() {
        var liveness =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-periodic-ack");
        long now = 100;

        liveness.admit(peer, "pipe", now);
        var first = liveness.tick(now).probes().getFirst();
        assertTrue(liveness.acknowledge(peer, "pipe", first.probeId(), now + 1));

        var periodic = liveness.tick(now + 1 + Duration.ofSeconds(5).toNanos()).probes().getFirst();
        assertTrue(
                liveness.acknowledge(
                        peer,
                        "pipe",
                        periodic.probeId(),
                        now + 2 + Duration.ofSeconds(5).toNanos()));
    }

    @Test
    void oldConnectionAckCannotRenewAReplacementConnection() {
        var liveness =
                new ZLinkServiceLivenessRegistry(Duration.ofSeconds(5), Duration.ofSeconds(15));
        RoutingId peer = RoutingId.from("peer-replaced");

        liveness.admit(peer, "old-pipe", 0);
        long oldProbe =
                liveness.tick(Duration.ofSeconds(5).toNanos()).probes().getFirst().probeId();

        liveness.admit(peer, "new-pipe", Duration.ofSeconds(6).toNanos());
        assertFalse(
                liveness.acknowledge(peer, "old-pipe", oldProbe, Duration.ofSeconds(7).toNanos()));
        assertEquals(
                List.of(peer), liveness.tick(Duration.ofSeconds(22).toNanos()).timedOutNodes());
    }

    @Test
    void topologySelectionCanExcludeAnAdmittedButNotReadyPeer() {
        var topology =
                new ZLinkServiceTopologyRegistry(descriptor("mesh", "local", 1, 1, List.of(), 100));
        var peerA =
                descriptor(
                        "mesh",
                        "peer-a",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                        100);
        var peerB =
                descriptor(
                        "mesh",
                        "peer-b",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                        100);
        topology.admit(peerA, "pipe-a", ServiceWireConstants.COMMAND_HELLO);
        topology.admit(peerB, "pipe-b", ServiceWireConstants.COMMAND_HELLO);

        assertEquals(
                RoutingId.from("peer-b"),
                topology.selectChannel(
                                "orders",
                                peer ->
                                        peer.descriptor()
                                                .nodeRoutingId()
                                                .equals(RoutingId.from("peer-b")))
                        .orElseThrow()
                        .descriptor()
                        .nodeRoutingId());
        assertFalse(topology.hasSelectableChannel("orders", ignored -> false));
    }

    @Test
    void readyLookupUsesTheCurrentOwnerTurn() {
        var lane = new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane();
        var topology =
                new ZLinkServiceTopologyRegistry(
                        descriptor("mesh", "local", 1, 1, List.of(), 100), lane);
        var peer = descriptor("mesh", "peer", 1, 1, List.of(), 100);
        topology.admit(peer, "route", ServiceWireConstants.COMMAND_ADMIT);
        assertTrue(
                lane.awaitTurn(
                        () ->
                                topology.isReady(
                                        topology.peerOrNullFromOwner(peer.nodeRoutingId()))));
    }

    @Test
    void channelSelectionPlanChangesOnlyWithTopologyReadiness() {
        var topology =
                new ZLinkServiceTopologyRegistry(descriptor("mesh", "local", 1, 1, List.of(), 100));
        var peerA =
                descriptor(
                        "mesh",
                        "peer-a",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                        100);
        var peerB =
                descriptor(
                        "mesh",
                        "peer-b",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 300)),
                        100);
        topology.admit(peerA, "pipe-a", ServiceWireConstants.COMMAND_HELLO);
        topology.admit(peerB, "pipe-b", ServiceWireConstants.COMMAND_HELLO);

        assertTrue(topology.selectReadyChannel("orders").isEmpty());
        assertEquals(
                ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                topology.admit(peerA, "pipe-a", ServiceWireConstants.COMMAND_ADMIT));
        assertEquals(
                ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                topology.admit(peerB, "pipe-b", ServiceWireConstants.COMMAND_ADMIT));
        assertEquals(
                List.of("peer-b", "peer-a", "peer-b", "peer-b"),
                java.util.stream.IntStream.range(0, 4)
                        .mapToObj(
                                ignored ->
                                        topology.selectReadyChannel("orders")
                                                .orElseThrow()
                                                .descriptor()
                                                .nodeRoutingId()
                                                .toString())
                        .toList());

        assertEquals(
                ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                topology.admit(peerB, "pipe-b-replaced", ServiceWireConstants.COMMAND_HELLO));
        for (int index = 0; index < 4; index++) {
            assertEquals(
                    peerA.nodeRoutingId(),
                    topology.selectReadyChannel("orders")
                            .orElseThrow()
                            .descriptor()
                            .nodeRoutingId());
        }
    }

    @Test
    void topologyReadinessPredicateCanReenterTheRegistry() {
        var topology =
                new ZLinkServiceTopologyRegistry(descriptor("mesh", "local", 1, 1, List.of(), 100));
        var peer =
                descriptor(
                        "mesh",
                        "peer-a",
                        1,
                        1,
                        List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                        100);
        topology.admit(peer, "pipe-a", ServiceWireConstants.COMMAND_HELLO);

        assertEquals(
                peer.nodeRoutingId(),
                topology.selectChannel(
                                "orders",
                                candidate ->
                                        topology.peer(candidate.descriptor().nodeRoutingId())
                                                .isPresent())
                        .orElseThrow()
                        .descriptor()
                        .nodeRoutingId());
    }

    @Test
    void mailboxSerializesEachOwnerWithoutAnOwnerAdmissionCap() {
        var mailbox = new ZLinkServiceMailbox();
        assertTrue(mailbox.tryEnqueue(record("node:a", ZLinkServiceMailbox.Domain.APPLICATION, 4)));
        assertTrue(mailbox.tryEnqueue(record("node:a", ZLinkServiceMailbox.Domain.APPLICATION, 4)));
        assertTrue(mailbox.tryEnqueue(record("node:a", ZLinkServiceMailbox.Domain.APPLICATION, 1)));
        assertTrue(mailbox.tryEnqueue(record("node:b", ZLinkServiceMailbox.Domain.APPLICATION, 1)));
        assertTrue(
                mailbox.tryEnqueue(record("peer:a", ZLinkServiceMailbox.Domain.INFRASTRUCTURE, 8)));

        var first = mailbox.tryClaim(ZLinkServiceMailbox.Domain.APPLICATION, 1, 256).orElseThrow();
        assertEquals(4, mailbox.pendingMessages(ZLinkServiceMailbox.Domain.APPLICATION));
        assertTrue(mailbox.tryEnqueue(record("node:a", ZLinkServiceMailbox.Domain.APPLICATION, 1)));
        assertTrue(mailbox.tryClaim(ZLinkServiceMailbox.Domain.APPLICATION, 1, 256).isPresent());
        assertTrue(mailbox.release(first));
        assertEquals(4, mailbox.pendingMessages(ZLinkServiceMailbox.Domain.APPLICATION));
        var second = mailbox.tryClaim(ZLinkServiceMailbox.Domain.APPLICATION, 1, 256).orElseThrow();
        assertEquals(first.owner(), second.owner());
        assertNotEquals(first.serial(), second.serial());
        assertTrue(mailbox.tryClaim(ZLinkServiceMailbox.Domain.INFRASTRUCTURE, 1, 256).isPresent());
    }

    @Test
    void locationAuthorityPublishesOpaqueCasChangesAndFencesOldVersion() {
        Instant storeNow = Instant.parse("2026-07-23T00:00:00Z");
        var authority = new ZLinkInMemoryLocationAuthority(() -> storeNow);
        List<ZLinkInMemoryLocationAuthority.Change> changes = new ArrayList<>();
        authority.subscribe(changes::add);

        var created =
                authority.compareExchange(
                        "zla1:a:1:a",
                        ZLinkInMemoryLocationAuthority.Expectation.expectMissing(),
                        ZLinkInMemoryLocationAuthority.Mutation.newObject(new byte[] {1, 2, 3}));
        assertEquals(ZLinkInMemoryLocationAuthority.CasKind.STORED, created.kind());
        byte[] callerCopy = created.snapshot().payload();
        callerCopy[0] = 9;
        assertArrayEquals(new byte[] {1, 2, 3}, authority.read("zla1:a:1:a").snapshot().payload());

        var moved =
                authority.compareExchange(
                        "zla1:a:1:a",
                        ZLinkInMemoryLocationAuthority.Expectation.version(
                                created.snapshot().storeVersion()),
                        ZLinkInMemoryLocationAuthority.Mutation.newOwner(new byte[] {4}));
        assertEquals(created.snapshot().objectGeneration(), moved.snapshot().objectGeneration());
        assertNotEquals(
                created.snapshot().authorityOwnerGeneration(),
                moved.snapshot().authorityOwnerGeneration());
        assertEquals(
                ZLinkInMemoryLocationAuthority.CasKind.CONFLICT,
                authority
                        .compareExchange(
                                "zla1:a:1:a",
                                ZLinkInMemoryLocationAuthority.Expectation.version(
                                        created.snapshot().storeVersion()),
                                ZLinkInMemoryLocationAuthority.Mutation.preserve(new byte[] {5}))
                        .kind());
        assertEquals(2, changes.size());
    }

    private static ZLinkServiceMailbox.Record record(
            String owner, ZLinkServiceMailbox.Domain domain, int bytes) {
        return new ZLinkServiceMailbox.Record(
                owner, domain, List.of(new byte[bytes]), null, null, null);
    }

    private static ZLinkServiceNodeDescriptor descriptor(
            String meshName,
            String rid,
            long lifecycle,
            long revision,
            List<ZLinkServiceNodeDescriptor.Channel> channels,
            int placementWeight) {
        return new ZLinkServiceNodeDescriptor(
                meshName,
                RoutingId.from(rid),
                lifecycle,
                revision,
                "inproc://" + rid,
                channels,
                ZLinkServiceNodeDescriptor.State.SERVING,
                "default",
                0,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.SERVER,
                placementWeight,
                100,
                10,
                0,
                0);
    }

    private static ZLinkServiceNodeDescriptor descriptorWithCapacity(
            String rid,
            int placementWeight,
            int activeLimit,
            int activeUsed,
            int pendingLimit,
            int pendingUsed) {
        return new ZLinkServiceNodeDescriptor(
                "mesh",
                RoutingId.from(rid),
                1,
                1,
                "inproc://" + rid,
                List.of(),
                ZLinkServiceNodeDescriptor.State.SERVING,
                "default",
                0,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.SERVER,
                placementWeight,
                activeLimit,
                pendingLimit,
                activeUsed,
                pendingUsed);
    }

    private static ZLinkServiceNodeDescriptor immutableMutation(
            ZLinkServiceNodeDescriptor current, String field) {
        return new ZLinkServiceNodeDescriptor(
                current.meshName(),
                current.nodeRoutingId(),
                current.lifecycleGeneration(),
                current.descriptorRevision() + 1,
                field.equals("endpoint")
                        ? current.advertisedEndpoint() + "-changed"
                        : current.advertisedEndpoint(),
                field.equals("channelSet")
                        ? List.of(new ZLinkServiceNodeDescriptor.Channel("payments", 100))
                        : current.channels(),
                current.state(),
                field.equals("securityIdentity")
                        ? current.securityIdentity() + "-changed"
                        : current.securityIdentity(),
                field.equals("applicationVersion")
                        ? current.applicationVersion() + 1
                        : current.applicationVersion(),
                field.equals("protocolCapabilities")
                        ? List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY, "optional-v1")
                        : current.protocolCapabilities(),
                field.equals("objectRole")
                        ? ZLinkServiceNodeDescriptor.ObjectRole.CLIENT
                        : current.objectRole(),
                current.placementWeight(),
                field.equals("activeCapacityLimit")
                        ? current.activeCapacityLimit() + 1
                        : current.activeCapacityLimit(),
                field.equals("pendingCapacityLimit")
                        ? current.pendingCapacityLimit() + 1
                        : current.pendingCapacityLimit(),
                current.activeCapacityUsed(),
                current.pendingCapacityUsed());
    }
}
