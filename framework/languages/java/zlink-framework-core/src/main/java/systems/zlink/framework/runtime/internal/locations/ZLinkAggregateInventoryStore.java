package systems.zlink.framework.runtime.internal.locations;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMissingCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreMutation;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreScanCursor;
import systems.zlink.framework.locationprovider.ZLinkStoreScanExpired;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPage;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreVersion;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Stores and validates immutable Location inventory records. */
final class ZLinkAggregateInventoryStore {
    static final int MAX_PAGE_ENTRIES = 1_024;
    static final int MAX_PAGE_BYTES = 1 << 20;
    // 64 item × 1 MiB = scan page 하나의 최대 보관 bytes 64 MiB, 네 언어 같은 값(#66).
    static final int INVENTORY_SCAN_PAGE_ITEMS = 64;
    private static final int MAX_TREE_LEVELS = 32;
    // How many times one cleanup restarts after an expired scan or a conflicting delete.
    private static final int MAX_CLEANUP_RESTARTS = 8;
    private static final String PREFIX = "zlink:v11:aggregate-inventory:";
    private static final HexFormat HEX = HexFormat.of();
    private static final ObjectMapper JSON =
            new ObjectMapper(
                            JsonFactory.builder()
                                    .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                                    .disable(JsonWriteFeature.WRITE_HEX_UPPER_CASE)
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final java.util.regex.Pattern SHA256 =
            java.util.regex.Pattern.compile("[0-9a-f]{64}");
    private static final java.util.regex.Pattern AUTHORITY_KEY_PREFIX =
            java.util.regex.Pattern.compile("zla1:[as]:[1-9][0-9]{0,2}:");
    private final ZLinkLocationStore provider;
    // Null when no host writes through this store.
    private final ZLinkWriterLease writer;

    ZLinkAggregateInventoryStore(ZLinkLocationStore provider) {
        this(provider, null);
    }

    ZLinkAggregateInventoryStore(ZLinkLocationStore provider, ZLinkWriterLease writer) {
        this.provider = Objects.requireNonNull(provider, "provider");
        this.writer = writer;
    }

    CompletionStage<Void> store(
            ZLinkAggregatePrepareRequest request, ZLinkStoreCancellation cancellation) {
        return store(request, cancellation, false).thenApply(ignored -> null);
    }

    CompletionStage<Boolean> storeForPrepare(
            ZLinkAggregatePrepareRequest request, ZLinkStoreCancellation cancellation) {
        return store(request, cancellation, true);
    }

    private CompletionStage<Boolean> store(
            ZLinkAggregatePrepareRequest request,
            ZLinkStoreCancellation cancellation,
            boolean reportConflict) {
        Tree tree = tree(entries(request.participants()));
        if (!Arrays.equals(tree.digest(), request.inventoryDigest())) {
            return failed(dataLost("aggregate inventory differs from the prepare request"));
        }
        var fence = new ZLinkAggregateFence(request.aggregateId(), request.aggregateGeneration());
        return store(fence, request.participants(), tree, cancellation)
                .thenApply(ignored -> false)
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = failure;
                            while (cause instanceof java.util.concurrent.CompletionException
                                    && cause.getCause() != null) {
                                cause = cause.getCause();
                            }
                            if (cause instanceof InventoryConflictException conflict) {
                                if (reportConflict) return completed(true);
                                if (conflict.key.equals(rootKey(fence))) {
                                    return failed(dataLost("immutable inventory root changed"));
                                }
                            }
                            return failed(failure);
                        });
    }

    CompletionStage<byte[]> store(
            ZLinkAggregateFence fence,
            List<ZLinkAggregateParticipant> participants,
            ZLinkStoreCancellation cancellation) {
        return store(fence, participants, tree(entries(participants)), cancellation);
    }

    private CompletionStage<byte[]> store(
            ZLinkAggregateFence fence,
            List<ZLinkAggregateParticipant> participants,
            Tree tree,
            ZLinkStoreCancellation cancellation) {
        var root = new ZLinkStorePut(rootKey(fence), canonical(tree.root()), null);
        String prefix = inventoryPrefix(fence);
        return matchesSealedRoot(root, cancellation)
                .thenCompose(
                        rootSealed -> {
                            if (rootSealed) return completed(tree.digest());
                            CompletionStage<Boolean> writes =
                                    writeParticipantBatches(
                                            fence, participants, 0, root, cancellation, prefix);
                            for (Page page : tree.pages()) {
                                var put =
                                        new ZLinkStorePut(
                                                pageKey(
                                                        fence,
                                                        page.reference().level(),
                                                        page.reference().index()),
                                                page.bytes(),
                                                null);
                                writes =
                                        writes.thenCompose(
                                                done ->
                                                        done
                                                                ? completed(true)
                                                                : writeImmutableBatch(
                                                                        List.of(put),
                                                                        root,
                                                                        cancellation,
                                                                        prefix));
                            }
                            return writes.thenCompose(
                                            done ->
                                                    done
                                                            ? completed(true)
                                                            : writeImmutableBatch(
                                                                    List.of(root),
                                                                    root,
                                                                    cancellation,
                                                                    prefix))
                                    .thenApply(ignored -> tree.digest());
                        });
    }

    private CompletionStage<Boolean> matchesSealedRoot(
            ZLinkStorePut root, ZLinkStoreCancellation cancellation) {
        return provider.read(root.key(), cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found))
                                return completed(false);
                            return Arrays.equals(found.value().bytes(), root.bytes())
                                    ? completed(true)
                                    : failed(immutableConflict(root.key()));
                        });
    }

    private CompletionStage<Boolean> writeParticipantBatches(
            ZLinkAggregateFence fence,
            List<ZLinkAggregateParticipant> participants,
            int startIndex,
            ZLinkStorePut root,
            ZLinkStoreCancellation cancellation,
            String scanPrefix) {
        if (startIndex >= participants.size()) return completed(false);

        List<ZLinkStorePut> batch = new ArrayList<>();
        var guards = guards(root);
        long batchBytes = guards.stream().mapToLong(ZLinkLocationStoreLimits::encodedBytes).sum();
        int nextIndex = startIndex;
        while (nextIndex < participants.size()
                && batch.size() + 2 + guards.size()
                        <= ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS) {
            var participant = participants.get(nextIndex);
            var payload =
                    new ZLinkStorePut(
                            participantPayloadKey(fence, nextIndex),
                            participant.authorityPayload(),
                            null);
            var membership =
                    new ZLinkStorePut(
                            participantMembershipKey(fence, nextIndex),
                            participant.membershipMutation(),
                            null);
            long pairBytes = immutablePutBytes(payload) + immutablePutBytes(membership);
            if (batchBytes + pairBytes > ZLinkLocationStoreLimits.MAXIMUM_ENCODED_BATCH_BYTES) {
                if (batch.isEmpty()) {
                    return failed(
                            new IllegalArgumentException(
                                    "aggregate inventory participant exceeds batch limits"));
                }
                break;
            }
            batch.add(payload);
            batch.add(membership);
            batchBytes += pairBytes;
            nextIndex++;
        }

        int next = nextIndex;
        return writeImmutableBatch(batch, root, cancellation, scanPrefix)
                .thenCompose(
                        rootSealed ->
                                rootSealed
                                        ? completed(true)
                                        : writeParticipantBatches(
                                                fence,
                                                participants,
                                                next,
                                                root,
                                                cancellation,
                                                scanPrefix));
    }

    private static long immutablePutBytes(ZLinkStorePut put) {
        return ZLinkLocationStoreLimits.encodedBytes(new ZLinkStoreMissingCondition(put.key()))
                + ZLinkLocationStoreLimits.encodedBytes(put);
    }

    private CompletionStage<Boolean> writeImmutableBatch(
            List<ZLinkStorePut> records,
            ZLinkStorePut root,
            ZLinkStoreCancellation cancellation,
            String scanPrefix) {
        List<ZLinkStoreCondition> conditions = guards(root);
        for (var record : records)
            if (record != root) conditions.add(new ZLinkStoreMissingCondition(record.key()));
        var request = new ZLinkStoreWriteRequest(conditions, new ArrayList<>(records));
        return provider.write(request, cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreWriteApplied) return completed(false);
                            if (!(result instanceof ZLinkStoreWriteConflict)) {
                                return failed(
                                        dataLost("aggregate inventory batch write is corrupt"));
                            }
                            return matchesSealedRoot(root, cancellation)
                                    .thenCompose(
                                            rootSealed ->
                                                    rootSealed
                                                            ? completed(true)
                                                            : requireWriter(cancellation)
                                                                    .thenCompose(
                                                                            ignored ->
                                                                                    verifyImmutableBatch(
                                                                                            records,
                                                                                            root,
                                                                                            cancellation,
                                                                                            scanPrefix)));
                        });
    }

    /** Every batch creates records from the missing root and the lease of the writing host. */
    private List<ZLinkStoreCondition> guards(ZLinkStorePut root) {
        List<ZLinkStoreCondition> guards = new ArrayList<>();
        guards.add(new ZLinkStoreMissingCondition(root.key()));
        if (writer != null) {
            var token = writer.token().orElseThrow(ZLinkWriterLease::ended);
            guards.add(
                    ZLinkOwnerLeaseRecordCodec.valueCondition(
                            token.ownerId(), token.leaseGeneration()));
        }
        return guards;
    }

    /** A refused batch must not be written again after the lease of this host ended. */
    private CompletionStage<Void> requireWriter(ZLinkStoreCancellation cancellation) {
        if (writer == null) return completed(null);
        var token = writer.token().orElseThrow(ZLinkWriterLease::ended);
        return provider.read(ZLinkOwnerLeaseRecordCodec.key(token.ownerId()), cancellation)
                .thenAccept(
                        lease -> {
                            if (!ZLinkProviderOwnerLeaseRepository.isLive(
                                    lease, token.ownerId(), token.leaseGeneration()))
                                throw ZLinkWriterLease.ended();
                        });
    }

    private CompletionStage<Boolean> verifyImmutableBatch(
            List<ZLinkStorePut> records,
            ZLinkStorePut root,
            ZLinkStoreCancellation cancellation,
            String scanPrefix) {
        var keys = new HashMap<ZLinkStoreKey, ZLinkStorePut>(records.size());
        records.forEach(record -> keys.put(record.key(), record));
        var matched = new HashSet<ZLinkStoreKey>();
        return scanImmutableBatchKeys(scanPrefix, keys, matched, null, cancellation, 0)
                .thenCompose(
                        ignored -> {
                            var missing =
                                    records.stream()
                                            .filter(record -> !matched.contains(record.key()))
                                            .toList();
                            return missing.isEmpty()
                                    ? completed(false)
                                    : writeImmutableBatch(missing, root, cancellation, scanPrefix);
                        });
    }

    private CompletionStage<Void> scanImmutableBatchKeys(
            String prefix,
            Map<ZLinkStoreKey, ZLinkStorePut> keys,
            Set<ZLinkStoreKey> matched,
            ZLinkStoreScanCursor cursor,
            ZLinkStoreCancellation cancellation,
            int restartCount) {
        return provider.scan(
                        new ZLinkStoreScanRequest(
                                prefix, cursor, ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreScanExpired) {
                                if (restartCount >= MAX_CLEANUP_RESTARTS) {
                                    return failed(
                                            dataLost(
                                                    "aggregate inventory conflict scan repeatedly expired"));
                                }
                                matched.clear();
                                return scanImmutableBatchKeys(
                                        prefix,
                                        keys,
                                        matched,
                                        null,
                                        cancellation,
                                        restartCount + 1);
                            }
                            var page = ((ZLinkStoreScanPageResult) result).value();
                            for (var item : page.items()) {
                                var record = keys.get(item.key());
                                if (record != null) {
                                    if (!Arrays.equals(item.value().bytes(), record.bytes())) {
                                        return failed(immutableConflict(item.key()));
                                    }
                                    matched.add(item.key());
                                }
                            }
                            return page.nextCursor() == null
                                    ? completed(null)
                                    : scanImmutableBatchKeys(
                                            prefix,
                                            keys,
                                            matched,
                                            page.nextCursor(),
                                            cancellation,
                                            restartCount);
                        });
    }

    static byte[] digest(List<ZLinkAggregateParticipant> participants) {
        return tree(entries(participants)).digest();
    }

    private static List<ObjectNode> entries(List<ZLinkAggregateParticipant> participants) {
        List<ObjectNode> entries = new ArrayList<>(participants.size());
        for (var participant : participants) {
            byte[] payload = participant.authorityPayload();
            byte[] membership = participant.membershipMutation();
            if (!validBodies(payload, membership)) {
                throw new IllegalArgumentException("aggregate participant body size is invalid");
            }
            ObjectNode entry =
                    JSON.createObjectNode()
                            .put("index", entries.size())
                            .put("authorityKey", participant.authorityKey())
                            .put("expectedStoreVersion", participant.expectedStoreVersion())
                            .put("ownerTransition", transition(participant.ownerTransition()))
                            .put("authorityPayloadSha256", hash(payload))
                            .put("membershipMutationSha256", hash(membership));
            validateEntry(entry, entries);
            entries.add(entry);
        }
        return entries;
    }

    CompletionStage<List<StoredParticipant>> load(
            ZLinkAggregateFence fence,
            int expectedCount,
            byte[] digest,
            ZLinkStoreCancellation cancellation) {
        return loadEntries(fence, expectedCount, digest, null, cancellation)
                .thenCompose(entries -> readParticipants(fence, entries, cancellation));
    }

    CompletionStage<Boolean> rootMissing(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return provider.read(rootKey(fence), cancellation)
                .thenApply(read -> !(read instanceof ZLinkStoreReadFound));
    }

    static boolean isMissingInventoryValue(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof MissingInventoryValue) return true;
        }
        return false;
    }

    CompletionStage<Integer> representativeIndex(
            ZLinkAggregateFence fence,
            int expectedCount,
            byte[] digest,
            ZLinkStoreCancellation cancellation) {
        return loadEntries(fence, expectedCount, digest, null, cancellation)
                .thenApply(
                        entries ->
                                ZLinkAggregatePrepareRequest.representativeIndex(
                                        entries, entry -> text(entry, "authorityKey")));
    }

    private CompletionStage<List<ObjectNode>> loadEntries(
            ZLinkAggregateFence fence,
            int expectedCount,
            byte[] digest,
            java.util.Set<String> pageKeys,
            ZLinkStoreCancellation cancellation) {
        return loadEntries(fence, expectedCount, digest, pageKeys, cancellation, null);
    }

    private CompletionStage<List<ObjectNode>> loadEntries(
            ZLinkAggregateFence fence,
            int expectedCount,
            byte[] digest,
            java.util.Set<String> pageKeys,
            ZLinkStoreCancellation cancellation,
            java.util.Map<String, ZLinkStoreVersion> pageVersions) {
        return readValue(rootKey(fence), cancellation)
                .thenCompose(
                        bytes -> {
                            ObjectNode root =
                                    object(
                                            bytes,
                                            "digestSha256",
                                            "totalCount",
                                            "topLevel",
                                            "topPages");
                            int count = number(root, "totalCount");
                            int level = number(root, "topLevel");
                            ArrayNode pages = array(root, "topPages");
                            if ((expectedCount >= 0 && count != expectedCount)
                                    || level >= MAX_TREE_LEVELS
                                    || pages.size() != (count == 0 ? 0 : 1)
                                    || (count == 0 && level != 0)
                                    || !text(root, "digestSha256").equals(HEX.formatHex(digest))) {
                                throw dataLost("aggregate inventory root does not match source");
                            }
                            List<ObjectNode> entries = new ArrayList<>();
                            int[] pageIndices = new int[level + 1];
                            CompletionStage<Void> reads =
                                    pages.isEmpty()
                                            ? completed(null)
                                            : readPage(
                                                    fence,
                                                    reference(pages.get(0)),
                                                    level,
                                                    count,
                                                    pageIndices,
                                                    entries,
                                                    pageKeys,
                                                    cancellation,
                                                    pageVersions);
                            return reads.thenApply(
                                    ignored -> {
                                        if (entries.size() != count
                                                || !Arrays.equals(tree(entries).digest(), digest)) {
                                            throw dataLost(
                                                    "aggregate inventory root checksum or partition is invalid");
                                        }
                                        return entries;
                                    });
                        });
    }

    private CompletionStage<Void> readPage(
            ZLinkAggregateFence fence,
            Reference reference,
            int level,
            int count,
            int[] pageIndices,
            List<ObjectNode> entries,
            java.util.Set<String> pageKeys,
            ZLinkStoreCancellation cancellation,
            java.util.Map<String, ZLinkStoreVersion> pageVersions) {
        if (reference.level() != level
                || reference.index() != pageIndices[level]++
                || reference.startIndex() != entries.size()
                || reference.entryCount() != count
                || count < 1) {
            throw dataLost("aggregate inventory pages are out of order");
        }
        var key = pageKey(fence, level, reference.index());
        if (pageKeys != null) pageKeys.add(key.value());
        return provider.read(key, cancellation)
                .thenCompose(
                        result -> {
                            if (!(result instanceof ZLinkStoreReadFound found))
                                return failed(missingValue(key));
                            byte[] bytes = found.value().bytes();
                            if (pageVersions != null)
                                pageVersions.put(key.value(), found.value().version());
                            if (bytes.length > MAX_PAGE_BYTES
                                    || !reference.sha256().equals(hash(bytes))) {
                                throw dataLost(
                                        "aggregate inventory page checksum is invalid: "
                                                + key.value());
                            }
                            ObjectNode page =
                                    object(
                                            bytes,
                                            "level",
                                            "index",
                                            "startIndex",
                                            "entryCount",
                                            "entries",
                                            "children");
                            if (number(page, "level") != level
                                    || number(page, "index") != reference.index()
                                    || number(page, "startIndex") != reference.startIndex()
                                    || number(page, "entryCount") != count) {
                                throw dataLost(
                                        "aggregate inventory page metadata differs from reference");
                            }
                            ArrayNode leaf = array(page, "entries");
                            ArrayNode children = array(page, "children");
                            if (level == 0) {
                                if (!children.isEmpty() || leaf.size() != count) {
                                    throw dataLost("aggregate inventory leaf count is invalid");
                                }
                                for (var node : leaf) {
                                    ObjectNode entry =
                                            object(
                                                    node,
                                                    "index",
                                                    "authorityKey",
                                                    "expectedStoreVersion",
                                                    "ownerTransition",
                                                    "authorityPayloadSha256",
                                                    "membershipMutationSha256");
                                    validateEntry(entry, entries);
                                    entries.add(entry);
                                }
                                return completed(null);
                            }
                            if (!leaf.isEmpty() || children.isEmpty()) {
                                throw dataLost("aggregate inventory index page is invalid");
                            }
                            CompletionStage<Void> childrenRead = completed(null);
                            int remaining = count;
                            for (var node : children) {
                                Reference child = reference(node);
                                if (child.entryCount() > remaining) {
                                    throw dataLost("aggregate inventory child count is invalid");
                                }
                                remaining -= child.entryCount();
                                childrenRead =
                                        childrenRead.thenCompose(
                                                ignored ->
                                                        readPage(
                                                                fence,
                                                                child,
                                                                level - 1,
                                                                child.entryCount(),
                                                                pageIndices,
                                                                entries,
                                                                pageKeys,
                                                                cancellation,
                                                                pageVersions));
                            }
                            if (remaining != 0) {
                                throw dataLost("aggregate inventory index count is invalid");
                            }
                            return childrenRead;
                        });
    }

    private static void validateEntry(ObjectNode entry, List<ObjectNode> entries) {
        String key = text(entry, "authorityKey");
        String version = text(entry, "expectedStoreVersion");
        if (number(entry, "index") != entries.size()
                || !canonicalAuthorityKey(key)
                || version.isEmpty()
                || utf8(version).length > 4096
                || (!entries.isEmpty()
                        && compareKeys(text(entries.getLast(), "authorityKey"), key) >= 0)) {
            throw dataLost("aggregate inventory entries are invalid or out of order");
        }
        transition(text(entry, "ownerTransition"));
        checksum(entry, "authorityPayloadSha256");
        checksum(entry, "membershipMutationSha256");
    }

    private static boolean canonicalAuthorityKey(String key) {
        if (utf8(key).length > 776 || !AUTHORITY_KEY_PREFIX.matcher(key).lookingAt()) {
            return false;
        }
        try {
            var identity =
                    systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.decode(key);
            return key.equals(
                    identity.kind().equals("actor")
                            ? systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec
                                    .actor(identity.id())
                            : systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                                    identity.id()));
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private CompletionStage<List<StoredParticipant>> readParticipants(
            ZLinkAggregateFence fence,
            List<ObjectNode> entries,
            ZLinkStoreCancellation cancellation) {
        List<StoredParticipant> participants = new ArrayList<>(entries.size());
        CompletionStage<Void> reads = completed(null);
        for (var entry : entries) {
            reads =
                    reads.thenCompose(
                            ignored -> appendParticipant(fence, entry, cancellation, participants));
        }
        return reads.thenApply(ignored -> List.copyOf(participants));
    }

    private CompletionStage<Void> appendParticipant(
            ZLinkAggregateFence fence,
            ObjectNode entry,
            ZLinkStoreCancellation cancellation,
            List<StoredParticipant> participants) {
        int index = number(entry, "index");
        var payloadKey = participantPayloadKey(fence, index);
        var membershipKey = participantMembershipKey(fence, index);
        return readValue(payloadKey, cancellation)
                .thenCompose(
                        payload ->
                                readValue(membershipKey, cancellation)
                                        .thenAccept(
                                                membership -> {
                                                    if (!validBodies(payload, membership)) {
                                                        throw dataLost(
                                                                "aggregate participant body is"
                                                                        + " invalid");
                                                    }
                                                    if (!hash(payload)
                                                            .equals(
                                                                    text(
                                                                            entry,
                                                                            "authorityPayloadSha256"))) {
                                                        throw dataLost(
                                                                "aggregate participant checksum is"
                                                                        + " invalid: "
                                                                        + payloadKey.value());
                                                    }
                                                    if (!hash(membership)
                                                            .equals(
                                                                    text(
                                                                            entry,
                                                                            "membershipMutationSha256"))) {
                                                        throw dataLost(
                                                                "aggregate participant checksum is"
                                                                        + " invalid: "
                                                                        + membershipKey.value());
                                                    }
                                                    participants.add(
                                                            new StoredParticipant(
                                                                    text(entry, "authorityKey"),
                                                                    text(
                                                                            entry,
                                                                            "expectedStoreVersion"),
                                                                    transition(
                                                                            text(
                                                                                    entry,
                                                                                    "ownerTransition")),
                                                                    payload,
                                                                    membership));
                                                }));
    }

    private static boolean validBodies(byte[] payload, byte[] membership) {
        return payload.length <= ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES
                && membership.length > 0
                && membership.length <= ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES;
    }

    /**
     * Deletes every immutable value belonging to one aggregate fence; the digest comes from the
     * root itself. See {@link #delete(ZLinkAggregateFence, byte[], ZLinkStoreCancellation)}.
     */
    CompletionStage<Void> delete(ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return delete(fence, null, cancellation);
    }

    /**
     * Deletes every immutable value belonging to one aggregate fence, in the spec order: pages and
     * participant change records first, the root next (01-location-runtime.ko.md:1685-1689). The
     * aggregate record is deleted by the caller after this method completes.
     *
     * <p>Nothing is deleted before the root, every page and every participant change record pass
     * the same checks as {@link #load}; a broken inventory fails with DataLost and keeps all bytes
     * and versions. A missing root with no remaining record means cleanup already finished. Every
     * item is also protected by the version observed in the scan page so a concurrent cleanup
     * cannot delete a replacement value.
     *
     * @param digest the root digest the aggregate record holds, or {@code null} to take it from the
     *     root when no aggregate record exists
     */
    CompletionStage<Void> delete(
            ZLinkAggregateFence fence, byte[] digest, ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(cancellation, "cancellation");
        return deleteVerified(fence, digest, cancellation, new CleanupRestartBudget());
    }

    private CompletionStage<Void> deleteVerified(
            ZLinkAggregateFence fence,
            byte[] digest,
            ZLinkStoreCancellation cancellation,
            CleanupRestartBudget restartBudget) {
        return verifyForDelete(fence, digest, cancellation, restartBudget)
                .thenCompose(
                        versions ->
                                delete(
                                        inventoryPrefix(fence),
                                        null,
                                        cancellation,
                                        restartBudget,
                                        versions))
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = failure;
                            while (cause instanceof java.util.concurrent.CompletionException
                                    && cause.getCause() != null) cause = cause.getCause();
                            if (!(cause instanceof VerifiedVersionChanged)) return failed(failure);
                            return deleteVerified(fence, digest, cancellation, restartBudget);
                        });
    }

    private CompletionStage<java.util.Map<String, ZLinkStoreVersion>> verifyForDelete(
            ZLinkAggregateFence fence,
            byte[] digest,
            ZLinkStoreCancellation cancellation,
            CleanupRestartBudget restartBudget) {
        return provider.read(rootKey(fence), cancellation)
                .thenCompose(
                        read -> {
                            // Without the aggregate record's digest (no record, or no root) there
                            // is nothing sealed to compare against: the prefix is deleted as it is,
                            // pages and participants first and the root last
                            // (01-location-runtime.ko.md:1688, :1691-1695).
                            if (digest == null || !(read instanceof ZLinkStoreReadFound)) {
                                return completed((java.util.Map<String, ZLinkStoreVersion>) null);
                            }
                            byte[] expected = digest;
                            ZLinkStoreVersion rootVersion =
                                    ((ZLinkStoreReadFound) read).value().version();
                            // Pages and participant records are deleted before the root, so a root
                            // whose children are already gone is an interrupted cleanup; every
                            // other mismatch is DataLost.
                            var pageKeys = new java.util.HashSet<String>();
                            var pageVersions = new java.util.HashMap<String, ZLinkStoreVersion>();
                            return loadEntries(
                                            fence,
                                            -1,
                                            expected,
                                            pageKeys,
                                            cancellation,
                                            pageVersions)
                                    .thenCompose(
                                            entries ->
                                                    verifyParticipantVersions(
                                                                    fence, entries, cancellation)
                                                            .thenCompose(
                                                                    versions ->
                                                                            requireNoUnlistedRecord(
                                                                                            fence,
                                                                                            entries
                                                                                                    .size(),
                                                                                            pageKeys,
                                                                                            cancellation,
                                                                                            restartBudget)
                                                                                    .thenApply(
                                                                                            ignored -> {
                                                                                                var
                                                                                                        allVersions =
                                                                                                                new java
                                                                                                                        .util
                                                                                                                        .HashMap<>(
                                                                                                                        pageVersions);
                                                                                                allVersions
                                                                                                        .putAll(
                                                                                                                versions);
                                                                                                allVersions
                                                                                                        .put(
                                                                                                                rootKey(
                                                                                                                                fence)
                                                                                                                        .value(),
                                                                                                                rootVersion);
                                                                                                return java
                                                                                                        .util
                                                                                                        .Map
                                                                                                        .copyOf(
                                                                                                                allVersions);
                                                                                            })))
                                    .handle(
                                            (versions, failure) -> {
                                                Throwable cause =
                                                        failure
                                                                                instanceof
                                                                                java.util.concurrent
                                                                                        .CompletionException
                                                                        && failure.getCause()
                                                                                != null
                                                                ? failure.getCause()
                                                                : failure;
                                                if (cause == null
                                                        || cause.getCause()
                                                                instanceof MissingInventoryValue) {
                                                    return CompletableFuture
                                                            .<java.util.Map<
                                                                            String,
                                                                            ZLinkStoreVersion>>
                                                                    completedFuture(null);
                                                }
                                                return CompletableFuture
                                                        .<java.util.Map<String, ZLinkStoreVersion>>
                                                                failedFuture(cause);
                                            })
                                    .thenCompose(stage -> stage);
                        });
    }

    // Participant verification reads are sequential; retained payload bytes are at most one record
    // (≤ 1 MiB).
    private CompletionStage<java.util.Map<String, ZLinkStoreVersion>> verifyParticipantVersions(
            ZLinkAggregateFence fence,
            List<ObjectNode> entries,
            ZLinkStoreCancellation cancellation) {
        var versions = new java.util.HashMap<String, ZLinkStoreVersion>();
        CompletionStage<Void> reads = completed(null);
        for (ObjectNode entry : entries) {
            int index = number(entry, "index");
            var payloadKey = participantPayloadKey(fence, index);
            var membershipKey = participantMembershipKey(fence, index);
            reads =
                    reads.thenCompose(
                            ignored ->
                                    provider.read(payloadKey, cancellation)
                                            .thenCompose(
                                                    payloadRead -> {
                                                        if (!(payloadRead
                                                                instanceof
                                                                ZLinkStoreReadFound payloadFound))
                                                            return failed(missingValue(payloadKey));
                                                        byte[] payload =
                                                                payloadFound.value().bytes();
                                                        if (payload.length > MAX_PAGE_BYTES
                                                                || !hash(payload)
                                                                        .equals(
                                                                                text(
                                                                                        entry,
                                                                                        "authorityPayloadSha256")))
                                                            return failed(
                                                                    dataLost(
                                                                            "aggregate participant checksum is invalid: "
                                                                                    + payloadKey
                                                                                            .value()));
                                                        versions.put(
                                                                payloadKey.value(),
                                                                payloadFound.value().version());
                                                        return provider.read(
                                                                        membershipKey, cancellation)
                                                                .thenAccept(
                                                                        membershipRead -> {
                                                                            if (!(membershipRead
                                                                                    instanceof
                                                                                    ZLinkStoreReadFound
                                                                                            membershipFound))
                                                                                throw missingValue(
                                                                                        membershipKey);
                                                                            byte[] membership =
                                                                                    membershipFound
                                                                                            .value()
                                                                                            .bytes();
                                                                            if (membership.length
                                                                                            == 0
                                                                                    || membership
                                                                                                    .length
                                                                                            > MAX_PAGE_BYTES
                                                                                    || !hash(membership)
                                                                                            .equals(
                                                                                                    text(
                                                                                                            entry,
                                                                                                            "membershipMutationSha256")))
                                                                                throw dataLost(
                                                                                        "aggregate participant checksum is invalid: "
                                                                                                + membershipKey
                                                                                                        .value());
                                                                            versions.put(
                                                                                    membershipKey
                                                                                            .value(),
                                                                                    membershipFound
                                                                                            .value()
                                                                                            .version());
                                                                        });
                                                    }));
        }
        return reads.thenApply(ignored -> java.util.Map.copyOf(versions));
    }

    private static RuntimeException missingValue(ZLinkStoreKey key) {
        return new ZLinkAggregateRelocationCoordinator.RelocationDataLostException(
                "aggregate inventory value is missing: " + key.value(),
                new MissingInventoryValue());
    }

    private static final class VerifiedVersionChanged extends RuntimeException {}

    private static final class CleanupRestartBudget {
        private int count;

        private void consume() {
            if (count >= MAX_CLEANUP_RESTARTS) throw restartLimit();
            count++;
        }
    }

    private static ZLinkFrameworkException restartLimit() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                "aggregate inventory cleanup repeatedly expired or conflicted");
    }

    // A record under the prefix that the sealed list does not name is not the list we verified
    // (01-location-runtime.ko.md:1662-1674): DataLost, nothing is deleted.
    private CompletionStage<Void> requireNoUnlistedRecord(
            ZLinkAggregateFence fence,
            int count,
            java.util.Set<String> pageKeys,
            ZLinkStoreCancellation cancellation,
            CleanupRestartBudget restartBudget) {
        var listed = new java.util.HashSet<>(pageKeys);
        listed.add(rootKey(fence).value());
        for (int index = 0; index < count; index++) {
            listed.add(participantPayloadKey(fence, index).value());
            listed.add(participantMembershipKey(fence, index).value());
        }
        return findUnlisted(inventoryPrefix(fence), null, listed, cancellation, restartBudget);
    }

    private CompletionStage<Void> findUnlisted(
            String prefix,
            ZLinkStoreScanCursor cursor,
            java.util.Set<String> listed,
            ZLinkStoreCancellation cancellation,
            CleanupRestartBudget restartBudget) {
        return provider.scan(
                        new ZLinkStoreScanRequest(prefix, cursor, INVENTORY_SCAN_PAGE_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreScanExpired) {
                                restartBudget.consume();
                                return findUnlisted(
                                        prefix, null, listed, cancellation, restartBudget);
                            }
                            ZLinkStoreScanPage page = ((ZLinkStoreScanPageResult) result).value();
                            for (var item : page.items()) {
                                if (!listed.contains(item.key().value())) {
                                    throw dataLost(
                                            "aggregate inventory holds a record outside the sealed"
                                                    + " list: "
                                                    + item.key().value());
                                }
                            }
                            return page.nextCursor() == null
                                    ? completed(null)
                                    : findUnlisted(
                                            prefix,
                                            page.nextCursor(),
                                            listed,
                                            cancellation,
                                            restartBudget);
                        });
    }

    private CompletionStage<Void> delete(
            String prefix,
            ZLinkStoreScanCursor cursor,
            ZLinkStoreCancellation cancellation,
            CleanupRestartBudget restartBudget,
            java.util.Map<String, ZLinkStoreVersion> verifiedVersions) {
        return provider.scan(
                        new ZLinkStoreScanRequest(prefix, cursor, INVENTORY_SCAN_PAGE_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreScanExpired) {
                                restartBudget.consume();
                                return delete(
                                        prefix,
                                        null,
                                        cancellation,
                                        restartBudget,
                                        verifiedVersions);
                            }
                            ZLinkStoreScanPage page = ((ZLinkStoreScanPageResult) result).value();
                            List<ZLinkStoreCondition> conditions = new ArrayList<>();
                            List<ZLinkStoreMutation> mutations = new ArrayList<>();
                            for (var item : page.items()) {
                                if (item.key().value().equals(prefix + "root")) continue;
                                ZLinkStoreVersion verified =
                                        verifiedVersions == null
                                                ? null
                                                : verifiedVersions.get(item.key().value());
                                if (verifiedVersions != null
                                        && (verified == null
                                                || !verified.equals(item.value().version())))
                                    restartBudget.consume();
                                if (verifiedVersions != null
                                        && (verified == null
                                                || !verified.equals(item.value().version())))
                                    return failed(new VerifiedVersionChanged());
                                conditions.add(
                                        new ZLinkStoreVersionCondition(
                                                item.key(),
                                                verified == null
                                                        ? item.value().version()
                                                        : verified));
                                mutations.add(new ZLinkStoreDelete(item.key()));
                            }
                            CompletionStage<Void> deleted =
                                    mutations.isEmpty()
                                            ? completed(null)
                                            : provider.write(
                                                            new ZLinkStoreWriteRequest(
                                                                    conditions, mutations),
                                                            cancellation)
                                                    .thenCompose(
                                                            write -> {
                                                                if (write
                                                                        instanceof
                                                                        ZLinkStoreWriteApplied) {
                                                                    return completed(null);
                                                                }
                                                                restartBudget.consume();
                                                                return failed(
                                                                        new VerifiedVersionChanged());
                                                            });
                            return deleted.thenCompose(
                                    ignored ->
                                            page.nextCursor() == null
                                                    ? deleteRoot(
                                                            prefix,
                                                            cancellation,
                                                            restartBudget,
                                                            verifiedVersions)
                                                    : delete(
                                                            prefix,
                                                            page.nextCursor(),
                                                            cancellation,
                                                            restartBudget,
                                                            verifiedVersions));
                        });
    }

    private CompletionStage<Void> deleteRoot(
            String prefix,
            ZLinkStoreCancellation cancellation,
            CleanupRestartBudget restartBudget,
            java.util.Map<String, ZLinkStoreVersion> verifiedVersions) {
        var root = new ZLinkStoreKey(prefix + "root");
        return provider.read(root, cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return completed(null);
                            }
                            ZLinkStoreVersion verified =
                                    verifiedVersions == null
                                            ? null
                                            : verifiedVersions.get(root.value());
                            if (verifiedVersions != null
                                    && (verified == null
                                            || !verified.equals(found.value().version())))
                                restartBudget.consume();
                            if (verifiedVersions != null
                                    && (verified == null
                                            || !verified.equals(found.value().version())))
                                return failed(new VerifiedVersionChanged());
                            return provider.write(
                                            new ZLinkStoreWriteRequest(
                                                    List.of(
                                                            new ZLinkStoreVersionCondition(
                                                                    root,
                                                                    verified == null
                                                                            ? found.value()
                                                                                    .version()
                                                                            : verified)),
                                                    List.of(new ZLinkStoreDelete(root))),
                                            cancellation)
                                    .thenCompose(
                                            write -> {
                                                if (write instanceof ZLinkStoreWriteApplied) {
                                                    return completed(null);
                                                }
                                                restartBudget.consume();
                                                return failed(new VerifiedVersionChanged());
                                            });
                        });
    }

    CompletionStage<byte[]> readParticipantPayload(
            ZLinkAggregateFence fence,
            int index,
            byte[] expectedHash,
            ZLinkStoreCancellation cancellation) {
        return readValue(participantPayloadKey(fence, index), cancellation)
                .thenApply(
                        payload -> {
                            if (payload.length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES
                                    || !Arrays.equals(expectedHash, sha256(payload))) {
                                throw dataLost("aggregate participant payload is invalid");
                            }
                            return payload;
                        });
    }

    private CompletionStage<byte[]> readValue(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        return provider.read(key, cancellation)
                .thenCompose(
                        result ->
                                result instanceof ZLinkStoreReadFound found
                                        ? completed(found.value().bytes())
                                        : failed(
                                                new ZLinkAggregateRelocationCoordinator
                                                        .RelocationDataLostException(
                                                        "aggregate inventory value is missing: "
                                                                + key.value(),
                                                        new MissingInventoryValue())));
    }

    private static InventoryConflictException immutableConflict(ZLinkStoreKey key) {
        return new InventoryConflictException(key);
    }

    static final class InventoryConflictException extends IllegalStateException {
        private final ZLinkStoreKey key;

        InventoryConflictException(ZLinkStoreKey key) {
            super("immutable aggregate inventory value changed: " + key.value());
            this.key = key;
        }
    }

    private static Tree tree(List<ObjectNode> entries) {
        List<Page> pages = new ArrayList<>();
        int level = 0;
        List<ObjectNode> top = pack(entries, level, pages);
        while (top.size() > 1) {
            top = pack(top, ++level, pages);
        }
        ObjectNode root =
                JSON.createObjectNode().put("totalCount", entries.size()).put("topLevel", level);
        root.putArray("topPages").addAll(top);
        byte[] digest = sha256(canonical(root));
        root.put("digestSha256", HEX.formatHex(digest));
        return new Tree(root, digest, pages);
    }

    private static List<ObjectNode> pack(List<ObjectNode> items, int level, List<Page> pages) {
        List<ObjectNode> references = new ArrayList<>();
        int startIndex = 0;
        int offset = 0;
        while (offset < items.size()) {
            int index = references.size();
            ObjectNode page =
                    JSON.createObjectNode()
                            .put("level", level)
                            .put("index", index)
                            .put("startIndex", startIndex)
                            .put("entryCount", 0);
            ArrayNode entries = page.putArray("entries");
            ArrayNode children = page.putArray("children");
            ArrayNode values = level == 0 ? entries : children;
            int overhead = canonical(page).length - 1;
            int elementBytes = 0;
            int count = 0;
            while (offset < items.size() && values.size() < MAX_PAGE_ENTRIES) {
                ObjectNode item = items.get(offset);
                int nextCount = count + (level == 0 ? 1 : number(item, "entryCount"));
                int nextBytes = elementBytes + canonical(item).length + (values.isEmpty() ? 0 : 1);
                if (overhead + Integer.toString(nextCount).length() + nextBytes
                        > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
                    if (values.isEmpty()) {
                        throw new IllegalArgumentException(
                                "aggregate inventory item exceeds 1 MiB");
                    }
                    break;
                }
                values.add(item);
                elementBytes = nextBytes;
                count = nextCount;
                offset++;
            }
            page.put("entryCount", count);
            byte[] bytes = canonical(page);
            var ref = new Reference(level, index, startIndex, count, hash(bytes));
            pages.add(new Page(ref, bytes));
            references.add(
                    JSON.createObjectNode()
                            .put("level", level)
                            .put("index", index)
                            .put("startIndex", startIndex)
                            .put("entryCount", count)
                            .put("sha256", ref.sha256()));
            startIndex += count;
        }
        return references;
    }

    static byte[] canonical(JsonNode value) {
        try {
            return utf8(JSON.writeValueAsString(sorted(value)));
        } catch (IOException failure) {
            throw dataLost("cannot encode canonical aggregate JSON");
        }
    }

    // The storage schema uses only nonnegative signed 32-bit JSON numbers.
    private static JsonNode sorted(JsonNode value) {
        if (value.isObject()) {
            var fields = new TreeMap<String, JsonNode>();
            value.fields()
                    .forEachRemaining(
                            field -> fields.put(field.getKey(), sorted(field.getValue())));
            return JSON.createObjectNode().setAll(fields);
        }
        if (value.isArray()) {
            ArrayNode result = JSON.createArrayNode();
            value.forEach(item -> result.add(sorted(item)));
            return result;
        }
        if (value.isTextual()
                && !StandardCharsets.UTF_8.newEncoder().canEncode(value.textValue())) {
            throw dataLost("invalid Unicode in aggregate JSON string");
        }
        return value;
    }

    static ObjectNode object(byte[] bytes, String... fields) {
        try {
            if (bytes.length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
                throw dataLost("aggregate JSON exceeds 1 MiB");
            }
            ObjectNode value = object(JSON.readTree(bytes), fields);
            if (!Arrays.equals(bytes, canonical(value))) {
                throw dataLost("noncanonical aggregate JSON");
            }
            return value;
        } catch (IOException failure) {
            throw dataLost("invalid aggregate JSON");
        }
    }

    static ObjectNode object(JsonNode value, String... fields) {
        if (!(value instanceof ObjectNode record) || record.size() != fields.length) {
            throw dataLost("invalid aggregate record fields");
        }
        for (String field : fields) {
            if (!record.has(field)) {
                throw dataLost("missing aggregate record field " + field);
            }
        }
        return record;
    }

    private static Reference reference(JsonNode node) {
        ObjectNode value = object(node, "level", "index", "startIndex", "entryCount", "sha256");
        return new Reference(
                number(value, "level"),
                number(value, "index"),
                number(value, "startIndex"),
                number(value, "entryCount"),
                checksum(value, "sha256"));
    }

    static String checksum(JsonNode value, String field) {
        String result = text(value, field);
        if (!SHA256.matcher(result).matches()) {
            throw dataLost("invalid aggregate checksum");
        }
        return result;
    }

    static String text(JsonNode value, String field) {
        if (!value.path(field).isTextual()) {
            throw dataLost("invalid aggregate field " + field);
        }
        return value.get(field).textValue();
    }

    static int number(JsonNode value, String field) {
        var number = value.path(field);
        if (!number.isIntegralNumber() || !number.canConvertToInt() || number.intValue() < 0) {
            throw dataLost("invalid aggregate field " + field);
        }
        return number.intValue();
    }

    private static ArrayNode array(JsonNode value, String field) {
        if (!(value.path(field) instanceof ArrayNode array) || array.size() > MAX_PAGE_ENTRIES) {
            throw dataLost("invalid aggregate field " + field);
        }
        return array;
    }

    private static String transition(ZLinkAuthorityGenerationTransition transition) {
        return transition == ZLinkAuthorityGenerationTransition.PRESERVE ? "preserve" : "newOwner";
    }

    private static ZLinkAuthorityGenerationTransition transition(String transition) {
        return switch (transition) {
            case "preserve" -> ZLinkAuthorityGenerationTransition.PRESERVE;
            case "newOwner" -> ZLinkAuthorityGenerationTransition.NEW_OWNER;
            default -> throw dataLost("invalid aggregate owner transition");
        };
    }

    private static byte[] utf8(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    static int compareKeys(String left, String right) {
        return Arrays.compareUnsigned(utf8(left), utf8(right));
    }

    static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static String hash(byte[] bytes) {
        return HEX.formatHex(sha256(bytes));
    }

    static ZLinkStoreKey rootKey(ZLinkAggregateFence fence) {
        return new ZLinkStoreKey(inventoryPrefix(fence) + "root");
    }

    private static ZLinkStoreKey pageKey(ZLinkAggregateFence fence, int level, int index) {
        return new ZLinkStoreKey(inventoryPrefix(fence) + "page:" + level + ":" + index);
    }

    private static String inventoryPrefix(ZLinkAggregateFence fence) {
        return PREFIX + fence.aggregateId() + ":" + fence.aggregateGeneration() + ":";
    }

    private static ZLinkStoreKey participantPayloadKey(ZLinkAggregateFence fence, int index) {
        return new ZLinkStoreKey(
                inventoryPrefix(fence) + "participant:" + index + ":authorityPayload");
    }

    private static ZLinkStoreKey participantMembershipKey(ZLinkAggregateFence fence, int index) {
        return new ZLinkStoreKey(
                inventoryPrefix(fence) + "participant:" + index + ":membershipMutation");
    }

    /** A page or participant record the root points to is not in the Store. */
    private static final class MissingInventoryValue extends RuntimeException {
        MissingInventoryValue() {
            super(null, null, false, false);
        }
    }

    private static ZLinkAggregateRelocationCoordinator.RelocationDataLostException dataLost(
            String message) {
        return new ZLinkAggregateRelocationCoordinator.RelocationDataLostException(message);
    }

    private static <T> CompletionStage<T> completed(T value) {
        return CompletableFuture.completedFuture(value);
    }

    private static <T> CompletionStage<T> failed(Throwable failure) {
        return CompletableFuture.failedFuture(failure);
    }

    record StoredParticipant(
            String authorityKey,
            String expectedStoreVersion,
            ZLinkAuthorityGenerationTransition ownerTransition,
            byte[] authorityPayload,
            byte[] membershipMutation) {}

    private record Tree(ObjectNode root, byte[] digest, List<Page> pages) {}

    private record Page(Reference reference, byte[] bytes) {}

    private record Reference(int level, int index, int startIndex, int entryCount, String sha256) {}
}
