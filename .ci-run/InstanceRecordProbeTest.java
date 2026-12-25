package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.locations.*;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec.State;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;

/** Prints the Instance Spot records that Java writes, and reads the ones that Node wrote. */
class InstanceRecordProbeTest {
    @Test
    void probe() throws Exception {
        var out = new StringBuilder();
        var provider = new ZLinkInMemoryProviderLocationStore();
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                new ZLinkProviderOwnerLeaseRepository(provider)
                                        .claim("owner-a", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .get())
                        .token();
        var descriptors = new ZLinkProviderDescriptorRepository(provider);
        var descriptor =
                ZLinkProviderAuthorityRepositoryTest.capacityDescriptor(
                        owner,
                        "mesh-a",
                        RoutingId.from("node-a"),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                        "TenantWorker",
                                        ZLinkObjectMaintenancePolicyKind.DISABLED,
                                        false,
                                        1)));
        descriptors
                .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get();
        var repository = new ZLinkProviderAuthorityRepository(provider, descriptors);
        var key = ZLinkAuthorityKeyCodec.spot("tenant:42");
        var reserved =
                ((ZLinkObjectReserved)
                                repository
                                        .reserve(
                                                new ZLinkObjectReservationRequest(
                                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                                        key,
                                                        "TenantWorker",
                                                        new byte[0],
                                                        new ZLinkMeshNodeDescriptorKey(
                                                                descriptor.meshName(),
                                                                descriptor.rid()),
                                                        1,
                                                        owner,
                                                        payload(State.CREATING, owner, descriptor),
                                                        ZLinkPlacementCapacityBundle.spot(
                                                                ZLinkPlacementObjectKind
                                                                        .INSTANCE_SPOT,
                                                                "TenantWorker",
                                                                1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        out.append("JAVA creating ").append(stored(provider, key)).append('\n');
        repository
                .commit(reserved, payload(State.READY, owner, descriptor), null, () -> false)
                .toCompletableFuture()
                .get();
        out.append("JAVA ready ").append(stored(provider, key)).append('\n');
        var node = Path.of(System.getenv("NODE_RECORDS"));
        if (Files.exists(node)) {
            for (var line : Files.readAllLines(node)) {
                var name = line.substring(0, line.indexOf(' '));
                var bytes = line.substring(name.length() + 1).getBytes(StandardCharsets.UTF_8);
                String result;
                try {
                    var record = ZLinkProviderAuthorityRepository.decode(bytes);
                    ZLinkAuthoritySnapshot.DecodedAuthority.read(
                            record.payload(), record.allocation().objectKind(), key);
                    result =
                            "read "
                                    + record.allocation().state()
                                    + " pending="
                                    + record.pendingCreation()
                                            .map(ZLinkPendingObjectCreation::reservationId);
                } catch (RuntimeException failure) {
                    result = "refused " + failure;
                }
                out.append("NODE ").append(name).append(' ').append(result).append('\n');
            }
        }
        Files.writeString(Path.of(System.getenv("PROBE_OUT")), out);
    }

    private static byte[] payload(
            State state, ZLinkLocationOwnerToken owner, ZLinkMeshNodeDescriptor descriptor) {
        return new ZLinkServiceAuthorityPayloadCodec()
                .encode(
                        new ZLinkServiceAuthorityPayloadCodec.InstanceSpotAuthority(
                                state,
                                "TenantWorker",
                                "tenant:42",
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                descriptor.meshName(),
                                descriptor.rid(),
                                1));
    }

    private static String stored(ZLinkInMemoryProviderLocationStore provider, String key) {
        var found =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(ZLinkAuthorityKeyCodec.storeKey(key), () -> false)
                                .toCompletableFuture()
                                .join());
        return new String(found.value().bytes(), StandardCharsets.UTF_8);
    }
}
