package systems.zlink.framework.runtime.internal.locations;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreValueCondition;

import java.io.IOException;

/**
 * Canonical owner-lease opaque record codec (21-location-runtime.md#2.4): NUL-preimage key {@code
 * owner-lease\0{OwnerId}}, value {@code {recordVersion:1, ownerId, leaseGeneration}}
 * (leaseGeneration a JSON string, since it's a 64-bit value).
 *
 * <p>Three independent readers of this same Redis row must agree byte-for-byte on this encoding:
 * {@link ZLinkProviderOwnerLeaseRepository} (the canonical writer), {@link
 * ZLinkProviderDescriptorRepository} (fences MeshNode/ClientServer/fanout writes against the
 * current lease), and {@link ZLinkProviderAuthorityRepository} (fences authority operations against
 * the current lease). This class is the single shared implementation so those three can't drift
 * apart.
 */
public final class ZLinkOwnerLeaseRecordCodec {
    private static final String RECORD = "owner-lease";

    /** Every owner lease key starts with it. */
    static final String PREFIX = RECORD + "\0";

    private static final int RECORD_VERSION = 1;
    private static final String FIELD_RECORD_VERSION = "recordVersion";
    private static final String FIELD_OWNER_ID = "ownerId";
    private static final String FIELD_LEASE_GENERATION = "leaseGeneration";
    private static final ObjectMapper JSON = new ObjectMapper();

    private ZLinkOwnerLeaseRecordCodec() {}

    public static ZLinkStoreKey key(String ownerId) {
        return ZLinkOpaqueRecordKey.of(RECORD, ownerId);
    }

    static byte[] encode(String ownerId, long leaseGeneration) {
        ObjectNode root = JSON.createObjectNode();
        root.put(FIELD_RECORD_VERSION, RECORD_VERSION);
        root.put(FIELD_OWNER_ID, ownerId);
        root.put(FIELD_LEASE_GENERATION, Long.toUnsignedString(leaseGeneration));
        try {
            return JSON.writeValueAsBytes(root);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Failed to encode owner lease record", error);
        }
    }

    public static ZLinkStoreValueCondition valueCondition(String ownerId, long leaseGeneration) {
        return new ZLinkStoreValueCondition(key(ownerId), encode(ownerId, leaseGeneration));
    }

    static Record decode(byte[] bytes) {
        try {
            JsonNode root = JSON.readTree(bytes);
            if (root.path(FIELD_RECORD_VERSION).asInt(-1) != RECORD_VERSION) {
                throw new IllegalStateException(
                        "Location Store owner lease record has an" + " unrecognized recordVersion");
            }
            if (!root.hasNonNull(FIELD_OWNER_ID)) {
                throw new IllegalStateException(
                        "Location Store owner lease record is missing" + " ownerId");
            }
            // Full-range unsigned parse: peers may issue 64-bit generation
            // values with bit 63 set, which Long.parseLong rejects.
            long leaseGeneration =
                    Long.parseUnsignedLong(root.path(FIELD_LEASE_GENERATION).asText());
            if (leaseGeneration == 0) {
                throw new IllegalStateException("Location Store owner lease generation is invalid");
            }
            return new Record(root.path(FIELD_OWNER_ID).asText(), leaseGeneration);
        } catch (IOException | RuntimeException failure) {
            throw new IllegalStateException(
                    "Location Store owner lease record is invalid", failure);
        }
    }

    record Record(String ownerId, long leaseGeneration) {}
}
