package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

public record ZLinkAggregatePrepareRequest(
        UUID aggregateId,
        long aggregateGeneration,
        List<ZLinkAggregateParticipant> participants,
        byte[] inventoryDigest,
        ZLinkMeshNodeDescriptorKey targetDescriptor,
        long targetDescriptorLifecycleGeneration,
        ZLinkPlacementCapacityBundle capacityBundle,
        ZLinkLocationOwnerToken targetOwner) {
    public ZLinkAggregatePrepareRequest(
            UUID aggregateId,
            long aggregateGeneration,
            List<ZLinkAggregateParticipant> participants,
            ZLinkMeshNodeDescriptorKey targetDescriptor,
            long targetDescriptorLifecycleGeneration,
            ZLinkPlacementCapacityBundle capacityBundle,
            ZLinkLocationOwnerToken targetOwner) {
        this(
                aggregateId,
                aggregateGeneration,
                participants,
                ZLinkAggregateInventoryStore.digest(participants),
                targetDescriptor,
                targetDescriptorLifecycleGeneration,
                capacityBundle,
                targetOwner);
    }

    public ZLinkAggregatePrepareRequest {
        Objects.requireNonNull(aggregateId, "aggregateId");
        if (aggregateId.getMostSignificantBits() == 0L
                && aggregateId.getLeastSignificantBits() == 0L) {
            throw new IllegalArgumentException("aggregateId must not be zero");
        }
        if (aggregateGeneration <= 0) {
            throw new IllegalArgumentException("aggregateGeneration must be positive");
        }
        participants = List.copyOf(Objects.requireNonNull(participants, "participants"));
        inventoryDigest = Objects.requireNonNull(inventoryDigest, "inventoryDigest").clone();
        if (inventoryDigest.length != 32) {
            throw new IllegalArgumentException("inventoryDigest must contain exactly 32 bytes");
        }
        Objects.requireNonNull(targetDescriptor, "targetDescriptor");
        if (targetDescriptorLifecycleGeneration == 0) {
            throw new IllegalArgumentException(
                    "targetDescriptorLifecycleGeneration must be non-zero");
        }
        Objects.requireNonNull(capacityBundle, "capacityBundle");
        Objects.requireNonNull(targetOwner, "targetOwner");
        byte[] previous = null;
        for (ZLinkAggregateParticipant participant : participants) {
            Objects.requireNonNull(participant, "participant");
            byte[] current = participant.authorityKey().getBytes(StandardCharsets.UTF_8);
            if (previous != null && Arrays.compareUnsigned(previous, current) >= 0) {
                throw new IllegalArgumentException(
                        "participants must be sorted by UTF-8 key bytes and unique");
            }
            previous = current;
        }
    }

    public int participantIndex(String authorityKey) {
        int start = 0;
        int end = participants.size();
        while (start < end) {
            int index = (start + end) >>> 1;
            int order =
                    ZLinkAggregateInventoryStore.compareKeys(
                            participants.get(index).authorityKey(), authorityKey);
            if (order == 0) return index;
            if (order < 0) start = index + 1;
            else end = index;
        }
        return -1;
    }

    public int representativeIndex() {
        return representativeIndex(participants, ZLinkAggregateParticipant::authorityKey);
    }

    /** A Spot is the root of its aggregate. Otherwise use the first canonical Actor key. */
    public static <T> int representativeIndex(List<T> participants, Function<T, String> key) {
        int selected = 0;
        String selectedKey = key.apply(participants.getFirst());
        boolean selectedSpot = ZLinkAuthorityKeyCodec.isSpot(selectedKey);
        for (int index = 1; index < participants.size(); index++) {
            String candidate = key.apply(participants.get(index));
            boolean candidateSpot = ZLinkAuthorityKeyCodec.isSpot(candidate);
            // Canonical authority keys contain only ASCII, including their escaped identities.
            if ((candidateSpot && !selectedSpot)
                    || (candidateSpot == selectedSpot && candidate.compareTo(selectedKey) < 0)) {
                selected = index;
                selectedKey = candidate;
                selectedSpot = candidateSpot;
            }
        }
        return selected;
    }

    @Override
    public byte[] inventoryDigest() {
        return inventoryDigest.clone();
    }
}
