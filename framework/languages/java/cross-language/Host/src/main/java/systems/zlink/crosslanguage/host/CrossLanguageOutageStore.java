package systems.zlink.crosslanguage.host;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.zip.CRC32C;

/** Test-only fault injection at the opaque Store boundary; the Location Store owns all data. */
public final class CrossLanguageOutageStore implements ZLinkLocationStore, AutoCloseable {

    private final ZLinkEtcdLocationStore store;
    private final ZLinkStoreKey descriptorKey;
    private final ZLinkStoreKey actorKey;
    private volatile boolean unavailable;
    private volatile boolean recovering;
    private volatile long descriptorLease;
    private final CompletableFuture<Void> failedOperation = new CompletableFuture<>();
    private final CompletableFuture<Void> descriptorSeen = new CompletableFuture<>();
    private final CompletableFuture<Void> descriptorRelease = new CompletableFuture<>();

    public CrossLanguageOutageStore(
            ZLinkEtcdLocationStore store, String meshName, String nodeRid, String actorId) {
        this.store = store;
        descriptorKey = key("mesh-node", meshName, RoutingId.from(nodeRid).toHex());
        actorKey = key("authority", "actor", actorId);
    }

    @Override
    public void close() {
        store.close();
    }

    public CompletionStage<Boolean> authorityMissing() {
        return store.read(actorKey, () -> false)
                .thenApply(result -> result instanceof ZLinkStoreReadMissing);
    }

    public CompletionStage<Authority> readAuthority() {
        return store.read(actorKey, () -> false)
                .thenApply(
                        result -> {
                            if (!(result instanceof ZLinkStoreReadFound found))
                                throw new IllegalStateException("actor authority missing");
                            return authority(found.value().bytes());
                        });
    }

    public CompletionStage<Long> readOwnerLease(String ownerId) {
        return store.read(key("owner-lease", ownerId), () -> false)
                .thenApply(
                        result ->
                                result instanceof ZLinkStoreReadFound found
                                        ? integer(json(found.value().bytes()), "leaseGeneration")
                                        : null);
    }

    public void outage() {
        unavailable = true;
    }

    public void recover(boolean expired) {
        recovering = expired;
        unavailable = false;
    }

    public CompletionStage<Void> failedOperation() {
        return failedOperation;
    }

    public long descriptorLease() {
        return descriptorLease;
    }

    public CompletionStage<Void> descriptorPending() {
        return descriptorSeen;
    }

    public CompletionStage<Void> releaseDescriptor() {
        return descriptorSeen.thenRun(() -> descriptorRelease.complete(null));
    }

    private <T> CompletionStage<T> failure() {
        failedOperation.complete(null);
        return CompletableFuture.failedFuture(
                new IllegalStateException("injected Location Store outage"));
    }

    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        if (unavailable) return failure();
        return store.read(key, cancellation);
    }

    @Override
    public CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        return unavailable ? failure() : store.scan(request, cancellation);
    }

    @Override
    public CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        if (unavailable) return failure();
        boolean descriptor =
                recovering
                        && !descriptorSeen.isDone()
                        && request.mutations().stream()
                                .anyMatch(
                                        mutation ->
                                                mutation instanceof ZLinkStorePut put
                                                        && descriptorKey.equals(put.key()));
        return store.write(request, cancellation)
                .thenCompose(
                        result -> {
                            if (!(result instanceof ZLinkStoreWriteApplied))
                                return CompletableFuture.completedFuture(result);
                            if (descriptor) {
                                descriptorLease =
                                        request.mutations().stream()
                                                .filter(
                                                        mutation ->
                                                                mutation
                                                                                instanceof
                                                                                ZLinkStorePut put
                                                                        && descriptorKey.equals(
                                                                                put.key()))
                                                .map(
                                                        mutation ->
                                                                integer(
                                                                        json(
                                                                                ((ZLinkStorePut)
                                                                                                mutation)
                                                                                        .bytes()),
                                                                        "leaseGeneration"))
                                                .findFirst()
                                                .orElseThrow();
                                descriptorSeen.complete(null);
                                return descriptorRelease.thenApply(ignored -> result);
                            }
                            return CompletableFuture.completedFuture(result);
                        });
    }

    /** Minimal observations of Location runtime section 2.4 and authority-payload-v1. */
    public record Authority(
            long objectGeneration,
            long authorityOwnerGeneration,
            String ownerId,
            long ownerLeaseGeneration,
            String meshName,
            String nodeRidHex,
            String lifecycleGeneration,
            boolean steadyReady) {
        public boolean sameIncarnation(Authority other) {
            return objectGeneration == other.objectGeneration
                    && authorityOwnerGeneration == other.authorityOwnerGeneration
                    && ownerId.equals(other.ownerId)
                    && meshName.equals(other.meshName)
                    && nodeRidHex.equals(other.nodeRidHex)
                    && lifecycleGeneration.equals(other.lifecycleGeneration);
        }
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    static ZLinkStoreKey key(String... segments) {
        for (String segment : segments) {
            if (segment.indexOf('\0') >= 0)
                throw new IllegalArgumentException("canonical key segment contains NUL");
        }
        return new ZLinkStoreKey(String.join("\0", segments));
    }

    static JsonNode json(byte[] bytes) {
        try {
            JsonNode root = JSON.readTree(bytes);
            if (!root.path("recordVersion").isInt() || root.path("recordVersion").intValue() != 1)
                throw new IllegalStateException("unsupported canonical Store record version");
            return root;
        } catch (java.io.IOException error) {
            throw new IllegalStateException("invalid canonical Store JSON", error);
        }
    }

    static String text(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (!value.isTextual())
            throw new IllegalStateException("canonical string missing: " + field);
        return value.textValue();
    }

    private static long integer(JsonNode node, String field) {
        return Long.parseLong(text(node, field));
    }

    private static Authority authority(byte[] bytes) {
        JsonNode root = json(bytes);
        JsonNode allocation = root.path("allocation");
        JsonNode descriptor = allocation.path("descriptor");
        boolean ready =
                root.path("pendingCreation").isNull()
                        && "active".equals(text(allocation, "state"))
                        && "actor".equals(text(allocation, "objectKind"))
                        && actorPayload(root).steadyReady();
        return new Authority(
                integer(root, "objectGeneration"),
                integer(root, "authorityOwnerGeneration"),
                text(root, "ownerId"),
                integer(root, "ownerLeaseGeneration"),
                text(descriptor, "meshName"),
                text(descriptor, "routingIdHex"),
                text(allocation, "descriptorLifecycleGeneration"),
                ready);
    }

    record ActorPayload(
            int operation,
            int state,
            String stableType,
            String actorId,
            String spot,
            String spotKind,
            boolean relocationAbsent,
            boolean activationAbsent) {
        boolean steadyReady() {
            return operation == 0 && state == 1 && relocationAbsent && activationAbsent;
        }
    }

    static ActorPayload actorPayload(JsonNode root) {
        byte[] payload = Base64.getDecoder().decode(text(root, "payload"));
        ByteBuffer envelope = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        if (envelope.remaining() < 15
                || envelope.getInt() != 0x5a4c4155
                || envelope.get() != 1
                || envelope.getShort() != 0)
            throw new IllegalStateException("invalid authority-payload-v1 header");
        int bodySize = envelope.getInt();
        if (bodySize != envelope.remaining() - 4)
            throw new IllegalStateException("invalid authority body length");
        CRC32C checksum = new CRC32C();
        checksum.update(payload, 0, payload.length - 4);
        if ((int) checksum.getValue() != envelope.getInt(payload.length - 4))
            throw new IllegalStateException("invalid authority CRC32C");
        int operation = Byte.toUnsignedInt(envelope.get());
        if (envelope.get() != 1) throw new IllegalStateException("authority is not an actor");
        int identitySize = Short.toUnsignedInt(envelope.getShort());
        int identityEnd = envelope.position() + identitySize;
        String stableType = readText(envelope);
        String actorId = readText(envelope);
        int state = Byte.toUnsignedInt(envelope.get());
        String spot = readText(envelope);
        envelope.getLong(); // Spot generation.
        String spotKind =
                switch (envelope.get()) {
                    case 1 -> "entry";
                    case 2 -> "user";
                    default -> throw new IllegalStateException("invalid actor Spot kind");
                };
        if (envelope.position() != identityEnd)
            throw new IllegalStateException("invalid actor authority identity length");
        skipText(envelope); // Owner ID.
        envelope.getLong(); // Owner lease generation.
        skipText(envelope); // Mesh name.
        skipText(envelope); // RID bytes use the same u8 length prefix.
        envelope.getLong(); // Node lifecycle generation.
        boolean relocationAbsent = emptySlot(envelope);
        boolean activationAbsent = emptySlot(envelope);
        if (envelope.position() != payload.length - 4)
            throw new IllegalStateException("trailing authority bytes");
        return new ActorPayload(
                operation,
                state,
                stableType,
                actorId,
                spot,
                spotKind,
                relocationAbsent,
                activationAbsent);
    }

    private static String readText(ByteBuffer bytes) {
        byte[] value = new byte[Byte.toUnsignedInt(bytes.get())];
        bytes.get(value);
        return new String(value, StandardCharsets.UTF_8);
    }

    private static void skipText(ByteBuffer bytes) {
        int length = Byte.toUnsignedInt(bytes.get());
        bytes.position(bytes.position() + length);
    }

    private static boolean emptySlot(ByteBuffer bytes) {
        int present = Byte.toUnsignedInt(bytes.get());
        long size = Integer.toUnsignedLong(bytes.getInt());
        if (present > 1 || size > bytes.remaining() || (present == 0 && size != 0))
            throw new IllegalStateException("invalid authority optional slot");
        bytes.position(Math.addExact(bytes.position(), Math.toIntExact(size)));
        return present == 0;
    }
}
