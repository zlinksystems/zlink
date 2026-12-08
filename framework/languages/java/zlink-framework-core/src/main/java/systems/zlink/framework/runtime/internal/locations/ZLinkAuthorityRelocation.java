package systems.zlink.framework.runtime.internal.locations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;

import java.util.List;
import java.util.UUID;

/** Immutable Location runtime §3.4 closed relocation value. */
public final class ZLinkAuthorityRelocation {
    private static final List<String> PHASES =
            List.of(
                    "preparing",
                    "captured",
                    "prepared",
                    "committed",
                    "activating",
                    "activated",
                    "cleaning",
                    "completed",
                    "aborted");
    private final ObjectNode value;

    public ZLinkAuthorityRelocation(JsonNode value) {
        object(value);
        uuid(value.get("relocationId"));
        String phase = text(value.get("phase"));
        if (!PHASES.contains(phase)) throw invalid();
        var source = value.get("source");
        fence(source);
        requireFieldCount(source, 4);
        JsonNode target = value.get("target");
        if (target == null) throw invalid();
        boolean beforeTarget = phase.equals("preparing") || phase.equals("captured");
        if (target.isNull()) {
            if (!beforeTarget && !phase.equals("aborted")) throw invalid();
        } else {
            if (beforeTarget) throw invalid();
            fence(target);
            integer(target.get("attemptGeneration"));
            requireFieldCount(target, 5);
        }
        var coordinator = value.get("coordinator");
        fence(coordinator);
        text(coordinator.get("expectedStoreVersion"));
        requireFieldCount(coordinator, 5);
        sha(value.get("sourceInventorySha256"));
        integer(value.get("applicationVersion"));
        requireFieldCount(value, 7);
        this.value = ((ObjectNode) value).deepCopy();
    }

    public ObjectNode json() {
        return value.deepCopy();
    }

    public UUID relocationId() {
        return UUID.fromString(value.get("relocationId").textValue());
    }

    public int phaseOrdinal() {
        return PHASES.indexOf(phase()) + 1;
    }

    /**
     * Ordered progress check. {@code aborted} is an unordered terminal: an aborted relocation has
     * reached only {@code aborted}, and no ordered phase reaches {@code aborted}.
     */
    public boolean hasReached(String phase) {
        if (!PHASES.contains(phase)) throw new IllegalArgumentException("Unknown relocation phase");
        if (aborted() || phase.equals("aborted")) return aborted() && phase.equals("aborted");
        return phaseOrdinal() >= PHASES.indexOf(phase) + 1;
    }

    public boolean targetPublicationPending() {
        return hasReached("committed");
    }

    public boolean prepared() {
        return phase().equals("prepared");
    }

    public enum CommitAttemptMatch {
        CURRENT,
        DIFFERENT_ATTEMPT,
        CLEARED;

        public boolean accepts(boolean committed) {
            return this == CURRENT || (committed && this == CLEARED);
        }
    }

    public static CommitAttemptMatch matchCommitAttempt(
            ZLinkAuthorityRelocation relocation, UUID relocationId, long attempt) {
        if (relocation == null || !relocation.relocationId().equals(relocationId)) {
            return CommitAttemptMatch.CLEARED;
        }
        var target = relocation.value.get("target");
        return !target.isNull() && integer(target.get("attemptGeneration")) == attempt
                ? CommitAttemptMatch.CURRENT
                : CommitAttemptMatch.DIFFERENT_ATTEMPT;
    }

    boolean matchesTarget(ZLinkLocationOwnerToken owner, RoutingId node, long nodeGeneration) {
        var target = value.get("target");
        return !target.isNull()
                && target.equals(
                        targetFence(
                                owner,
                                node,
                                nodeGeneration,
                                integer(target.get("attemptGeneration"))));
    }

    /** The same prepared authority may advance the attempt by one. */
    public boolean permitsAttemptReplacement(ZLinkAuthorityRelocation next) {
        if (!prepared() || next == null || !next.prepared()) return false;
        long attempt = integer(value.get("target").get("attemptGeneration"));
        long requested = integer(next.value.get("target").get("attemptGeneration"));
        if (attempt == requested || !acceptsTargetAttempt(attempt, requested)) return false;
        ObjectNode expected = json();
        ((ObjectNode) expected.get("target"))
                .put("attemptGeneration", Long.toUnsignedString(requested));
        return expected.equals(next.value);
    }

    public static boolean acceptsTargetAttempt(long current, long requested) {
        return requested != 0
                && (requested == current || (current != -1L && requested == current + 1));
    }

    /** Compares the prepared record with the same record observed in another phase. */
    boolean matchesPrepared(ZLinkAuthorityRelocation expected) {
        return expected.prepared() && expected.equals(prepared() ? this : phase("prepared"));
    }

    public boolean captured() {
        return phase().equals("captured");
    }

    public boolean aborted() {
        return phase().equals("aborted");
    }

    public String phase() {
        return value.get("phase").textValue();
    }

    public JsonNode source() {
        return value.get("source").deepCopy();
    }

    public JsonNode target() {
        return value.get("target").deepCopy();
    }

    public JsonNode coordinator() {
        return value.get("coordinator").deepCopy();
    }

    String sourceInventorySha256() {
        return value.get("sourceInventorySha256").textValue();
    }

    public long applicationVersion() {
        return integer(value.get("applicationVersion"));
    }

    public ZLinkAuthorityRelocation phase(String phase) {
        ObjectNode next = json();
        next.put("phase", phase);
        return new ZLinkAuthorityRelocation(next);
    }

    public String coordinatorExpectedStoreVersion() {
        return value.get("coordinator").get("expectedStoreVersion").textValue();
    }

    public static ZLinkCanonicalRelocationAuthorityStateCodec.Published publication(
            ZLinkAuthoritySnapshot snapshot, long requestAggregateGeneration) {
        ZLinkAuthorityRelocation relocation = snapshot.relocation();
        if (relocation == null)
            return ZLinkCanonicalRelocationAuthorityStateCodec.decode(snapshot.payload());
        var source = relocation.source();
        var target = relocation.target();
        var coordinator = relocation.coordinator();
        long generation =
                snapshot.aggregateGeneration() == 0
                        ? requestAggregateGeneration
                        : snapshot.aggregateGeneration();
        return new ZLinkCanonicalRelocationAuthorityStateCodec.Published(
                relocation.relocationId(),
                generation,
                target.isNull()
                        ? 0
                        : ZLinkAuthorityRelocation.integer(target.get("attemptGeneration")),
                null,
                0,
                source.get("ownerId").asText(),
                ZLinkAuthorityRelocation.integer(source.get("ownerLeaseGeneration")),
                RoutingId.fromHex(source.get("nodeRid").asText()),
                ZLinkAuthorityRelocation.integer(source.get("nodeGeneration")),
                target.isNull()
                        ? RoutingId.from(new byte[0])
                        : RoutingId.fromHex(target.get("nodeRid").asText()),
                target.isNull()
                        ? 0
                        : ZLinkAuthorityRelocation.integer(target.get("nodeGeneration")),
                target.isNull() ? "" : target.get("ownerId").asText(),
                target.isNull()
                        ? 0
                        : ZLinkAuthorityRelocation.integer(target.get("ownerLeaseGeneration")),
                coordinator.get("ownerId").asText(),
                ZLinkAuthorityRelocation.integer(coordinator.get("ownerLeaseGeneration")),
                RoutingId.fromHex(coordinator.get("nodeRid").asText()),
                ZLinkAuthorityRelocation.integer(coordinator.get("nodeGeneration")),
                relocation.coordinatorExpectedStoreVersion(),
                relocation.phaseOrdinal(),
                relocation.applicationVersion(),
                0,
                snapshot.payload());
    }

    static ZLinkAuthorityRelocation preparing(
            ZLinkAuthoritySnapshot snapshot,
            ZLinkAuthoritySnapshot primary,
            UUID id,
            String digest,
            long applicationVersion) {
        ObjectNode value = JsonNodeFactory.instance.objectNode();
        value.put("relocationId", id.toString());
        value.put("phase", "preparing");
        value.set("source", fence(snapshot));
        value.putNull("target");
        ObjectNode coordinator = fence(primary);
        coordinator.put("expectedStoreVersion", primary.storeVersion());
        value.set("coordinator", coordinator);
        value.put("sourceInventorySha256", digest);
        value.put("applicationVersion", Long.toUnsignedString(applicationVersion));
        return new ZLinkAuthorityRelocation(value);
    }

    static ZLinkAuthorityRelocation prepared(
            ZLinkAuthoritySnapshot snapshot,
            ZLinkAggregateRelocationCoordinator.Request request,
            byte[] digest) {
        var existing = snapshot.relocation();
        var root = ZLinkServiceRelocationEnvelopeCodec.decode(request.root());
        if (root.relocationHigh() != request.aggregateId().getMostSignificantBits()
                || root.relocationLow() != request.aggregateId().getLeastSignificantBits())
            throw new IllegalArgumentException("Relocation root identity differs");
        var legacy =
                existing == null
                        ? ZLinkCanonicalRelocationAuthorityStateCodec.decode(snapshot.payload())
                        : null;
        if (legacy != null
                && (!legacy.aggregateId().equals(request.aggregateId())
                        || (legacy.phase() != 2
                                && (!legacy.targetNodeRid().equals(request.targetDescriptor().rid())
                                        || legacy.targetNodeGeneration()
                                                != request.targetDescriptorLifecycleGeneration()
                                        || !legacy.targetOwnerId()
                                                .equals(request.targetOwner().ownerId())
                                        || legacy.targetOwnerLeaseGeneration()
                                                != request.targetOwner().leaseGeneration()))))
            throw new IllegalArgumentException("Legacy relocation successor fence differs");
        var value =
                existing == null
                        ? com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode()
                        : existing.json();
        if (existing != null && !existing.relocationId().equals(request.aggregateId()))
            throw new IllegalArgumentException("Relocation identity differs");
        value.put("relocationId", request.aggregateId().toString());
        if (existing == null) {
            var source = fence(snapshot);
            var coordinator = fence(snapshot);
            if (legacy != null) {
                source.put("nodeRid", legacy.sourceNodeRid().toHex());
                source.put("nodeGeneration", Long.toUnsignedString(legacy.sourceNodeGeneration()));
                source.put("ownerId", legacy.sourceOwnerId());
                source.put(
                        "ownerLeaseGeneration",
                        Long.toUnsignedString(legacy.sourceOwnerLeaseGeneration()));
                coordinator.put("nodeRid", legacy.coordinatorNodeRid().toHex());
                coordinator.put(
                        "nodeGeneration",
                        Long.toUnsignedString(legacy.coordinatorNodeGeneration()));
                coordinator.put("ownerId", legacy.coordinatorOwnerId());
                coordinator.put(
                        "ownerLeaseGeneration",
                        Long.toUnsignedString(legacy.coordinatorLeaseGeneration()));
            }
            value.set("source", source);
            coordinator.put(
                    "expectedStoreVersion",
                    legacy == null
                            ? request.coordinatorExpectedStoreVersion()
                            : legacy.coordinatorExpectedStoreVersion());
            value.set("coordinator", coordinator);
            value.put("sourceInventorySha256", java.util.HexFormat.of().formatHex(digest));
            value.put("applicationVersion", Long.toUnsignedString(root.applicationVersion()));
        }
        var target =
                targetFence(
                        request.targetOwner(),
                        request.targetDescriptor().rid(),
                        request.targetDescriptorLifecycleGeneration(),
                        request.targetAttemptGeneration());
        var prepared = withPreparedTarget(value, target);
        if (existing != null
                && !(existing.captured()
                        && acceptsTargetAttempt(0, request.targetAttemptGeneration()))
                && !existing.equals(prepared)
                && !existing.permitsAttemptReplacement(prepared)) {
            throw new ZLinkAggregateRelocationCoordinator.AuthorityConflictException(
                    new ZLinkAuthorityConflict(snapshot));
        }
        return prepared;
    }

    ZLinkAuthorityRelocation forPreparedTarget(
            ZLinkLocationOwnerToken owner, RoutingId node, long nodeGeneration, long attempt) {
        return withPreparedTarget(json(), targetFence(owner, node, nodeGeneration, attempt));
    }

    private static ObjectNode targetFence(
            ZLinkLocationOwnerToken owner, RoutingId node, long nodeGeneration, long attempt) {
        var target = JsonNodeFactory.instance.objectNode();
        target.put("nodeRid", node.toHex());
        target.put("nodeGeneration", Long.toUnsignedString(nodeGeneration));
        target.put("ownerId", owner.ownerId());
        target.put("ownerLeaseGeneration", Long.toUnsignedString(owner.leaseGeneration()));
        target.put("attemptGeneration", Long.toUnsignedString(attempt));
        return target;
    }

    private static ZLinkAuthorityRelocation withPreparedTarget(
            ObjectNode value, ObjectNode target) {
        value.put("phase", "prepared");
        value.set("target", target);
        return new ZLinkAuthorityRelocation(value);
    }

    static ObjectNode fence(ZLinkAuthoritySnapshot snapshot) {
        ObjectNode result = JsonNodeFactory.instance.objectNode();
        result.put("nodeRid", snapshot.allocation().descriptor().rid().toHex());
        result.put(
                "nodeGeneration",
                Long.toUnsignedString(snapshot.allocation().descriptorLifecycleGeneration()));
        result.put("ownerId", snapshot.ownerId());
        result.put("ownerLeaseGeneration", Long.toUnsignedString(snapshot.ownerLeaseGeneration()));
        return result;
    }

    static void object(JsonNode value) {
        if (value == null || !value.isObject()) throw invalid();
    }

    static String text(JsonNode value) {
        if (value == null || !value.isTextual() || value.textValue().isEmpty()) throw invalid();
        return value.textValue();
    }

    static long integer(JsonNode value) {
        String text = text(value);
        if (!text.matches("0|[1-9][0-9]*")) throw invalid();
        try {
            return Long.parseUnsignedLong(text);
        } catch (NumberFormatException invalid) {
            throw invalid();
        }
    }

    static void uuid(JsonNode value) {
        if (!text(value).matches("[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")) throw invalid();
    }

    static void sha(JsonNode value) {
        if (!text(value).matches("[0-9a-f]{64}")) throw invalid();
    }

    private static void requireFieldCount(JsonNode value, int expected) {
        if (value.size() != expected) {
            throw new ZLinkAggregateRelocationCoordinator.RelocationDataLostException(
                    "Location Store relocation record contains an unknown field.");
        }
    }

    private static void fence(JsonNode value) {
        object(value);
        if (!text(value.get("nodeRid")).matches("(?:[0-9a-f]{2})+")) throw invalid();
        integer(value.get("nodeGeneration"));
        text(value.get("ownerId"));
        integer(value.get("ownerLeaseGeneration"));
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid authority aggregate relocation");
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ZLinkAuthorityRelocation relocation
                && value.equals(relocation.value);
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }
}
