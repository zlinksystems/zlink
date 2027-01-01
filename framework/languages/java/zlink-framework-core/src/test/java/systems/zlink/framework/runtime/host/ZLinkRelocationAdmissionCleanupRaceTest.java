/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.WAIT;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.assertRelocated;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.await;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.clearGates;
import static systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.gate;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Gate;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.HeldCall;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Hosts;
import systems.zlink.framework.runtime.host.ZLinkRelocationPreflightWorkloadTest.Kind;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkRelocationAdmissionCleanupRaceTest {
    @AfterEach
    void tearDown() {
        clearGates();
    }

    @Test
    void inboundJoinPostCommitCleanupBlocksHostRelocateUntilNormalized() throws Exception {
        try (var hosts = new Hosts()) {
            String heldRoom = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "held-room", "");
            String openRoom = hosts.createOnSource(Kind.SPOT_WIDE_SPOT, "open-room", "");
            String heldActor = hosts.createOnTarget(Kind.ACTOR, "held-actor", "");
            String normalizingActor = hosts.createOnTarget(Kind.ACTOR, "norm-actor", "");

            var joinAdmission = gate("join:" + heldRoom);
            var heldJoin = hosts.beginJoinFromTarget(heldActor, heldRoom);
            await(joinAdmission.entered);

            var actorKey =
                    ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(normalizingActor));
            var sawRelocationRecord = new AtomicBoolean();
            var armedNormalization = new AtomicBoolean();
            var normalizeGate = new Gate();
            hosts.sourceStore.onWrite =
                    request -> {
                        for (var mutation : request.mutations()) {
                            if (!(mutation instanceof ZLinkStorePut put)
                                    || !actorKey.equals(put.key())) {
                                continue;
                            }
                            String payload = new String(put.bytes(), StandardCharsets.UTF_8);
                            if (payload.contains("\"relocation\"")) {
                                sawRelocationRecord.set(true);
                            } else if (sawRelocationRecord.get()
                                    && armedNormalization.compareAndSet(false, true)) {
                                hosts.sourceStore.heldWrite.set(
                                        new HeldCall(actorKey, normalizeGate));
                            }
                        }
                    };

            var normalizingJoin = hosts.beginJoinFromTarget(normalizingActor, openRoom);
            try {
                // Pin the post-commit normalization write inside CommittedCleanup (Common
                // relocation §9) where the relocation field is cleared from the authority record.
                await(normalizeGate.entered);

                // While post-commit cleanup is pending, a single Host Relocate must return
                // Blocked/OperationInProgress without closing admission.
                var blocked = await(hosts.relocate(WAIT));
                assertEquals(ZLinkFrameworkRelocationOutcome.BLOCKED, blocked.outcome());
                assertEquals(
                        ZLinkFrameworkRelocationReason.OPERATION_IN_PROGRESS, blocked.reason());
                assertFalse(hosts.allAdmissionsClosed());

                // Re-attempting Host Relocate after OperationInProgress (Host relocation §6)
                // closes admission once the post-commit cleanup completes.
                var operationInProgressCount = new AtomicInteger();
                var relocation =
                        ZLinkRelocationMembershipAdmissionTest
                                .beginRelocationAndAwaitAdmissionsClosed(
                                        hosts,
                                        () -> {
                                            operationInProgressCount.incrementAndGet();
                                            normalizeGate.release.complete(null);
                                        });
                assertTrue(operationInProgressCount.get() > 0);
                assertTrue(hosts.allAdmissionsClosed());

                assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(normalizingJoin));

                joinAdmission.release.complete(null);
                assertRelocated(relocation);
                assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(heldJoin));
            } finally {
                hosts.sourceStore.onWrite = null;
                normalizeGate.release.complete(null);
                joinAdmission.release.complete(null);
            }
        }
    }
}
