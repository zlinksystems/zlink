package systems.zlink.framework.runtime.internal.locations;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.io.IOException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Location §3.5. The provider owns raw versions. Only this repository interprets isolation records.
 */
final class ZLinkAuthorityIsolation {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final String PREFIX = "authority-isolation";
    private static final ZLinkStoreKey REVISION = new ZLinkStoreKey(PREFIX + "-revision");
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ZLinkLocationStore provider;
    // Retain only leases observed without an ACK after the deadline. A prior owner named
    // in the JSON is not itself evidence that this generation survived to the scan.
    private final ConcurrentHashMap<Marker, Set<ZLinkLocationOwnerToken>> unconfirmed =
            new ConcurrentHashMap<>();

    ZLinkAuthorityIsolation(ZLinkLocationStore provider) {
        this.provider = provider;
    }

    private static ZLinkStoreKey markerKey(String authority) {
        var identity = ZLinkAuthorityKeyCodec.decode(authority);
        return ZLinkOpaqueRecordKey.of(PREFIX, identity.kind(), identity.id());
    }

    /** A projected aggregate version cannot fence a malformed provider row. */
    CompletionStage<Boolean> isolate(
            String authority, ZLinkStoreValue broken, ZLinkStoreCancellation cancellation) {
        var key = markerKey(authority);
        return provider.read(key, cancellation)
                .thenCompose(
                        existing -> {
                            if (existing instanceof ZLinkStoreReadFound found)
                                return confirmMarker(
                                        key, broken.version(), found.value(), cancellation);
                            return revision(cancellation)
                                    .thenCompose(
                                            previous ->
                                                    createMarker(
                                                            authority,
                                                            broken.version(),
                                                            previous,
                                                            cancellation));
                        });
    }

    private CompletionStage<Boolean> createMarker(
            String authority,
            ZLinkStoreVersion version,
            Revision previous,
            ZLinkStoreCancellation cancellation) {
        var key = markerKey(authority);
        var generation = new byte[16];
        RANDOM.nextBytes(generation);
        var marker = new Marker(authority, HexFormat.of().formatHex(generation), version, null);
        var batch =
                new ZLinkStoreWriteRequest(
                        List.of(
                                new ZLinkStoreVersionCondition(
                                        ZLinkAuthorityKeyCodec.storeKey(authority), version),
                                new ZLinkStoreMissingCondition(key),
                                previous.condition()),
                        List.of(marker.put(), previous.advance()));
        // A reply can be lost after commit. Reconcile the marker before choosing q.
        return CompletableFuture.completedFuture(batch)
                .thenCompose(request -> provider.write(request, cancellation))
                .<CompletionStage<Boolean>>handle(
                        (result, error) -> {
                            if (error != null) {
                                if (!(error.getCause() instanceof ZLinkLocationStoreFailure))
                                    return CompletableFuture.failedFuture(error);
                                return provider.read(key, cancellation)
                                        .thenCompose(
                                                confirmed ->
                                                        confirmed
                                                                        instanceof
                                                                        ZLinkStoreReadFound saved
                                                                ? confirmMarker(
                                                                        key,
                                                                        version,
                                                                        saved.value(),
                                                                        cancellation)
                                                                : CompletableFuture.failedFuture(
                                                                        error));
                            }
                            if (!(result instanceof ZLinkStoreWriteApplied applied))
                                return CompletableFuture.completedFuture(false);
                            return stamp(
                                    marker,
                                    applied.putVersions().get(key),
                                    applied.storeNow(),
                                    cancellation);
                        })
                .thenCompose(stage -> stage);
    }

    private CompletionStage<Boolean> confirmMarker(
            ZLinkStoreKey key,
            ZLinkStoreVersion broken,
            ZLinkStoreValue value,
            ZLinkStoreCancellation cancellation) {
        var marker = Marker.read(key, value);
        if (!marker.version().equals(broken))
            throw new IllegalStateException("Isolation marker and authority version disagree");
        return marker.isolatedAt() == null
                ? stamp(marker, value.version(), value.storeNow(), cancellation)
                : CompletableFuture.completedFuture(true);
    }

    /** Filling q does not change the marker set. A competing exact reader can only set it once. */
    private CompletionStage<Boolean> stamp(
            Marker marker,
            ZLinkStoreVersion version,
            Instant storeNow,
            ZLinkStoreCancellation cancellation) {
        var stamped =
                new Marker(marker.authority(), marker.generation(), marker.version(), storeNow);
        var request =
                new ZLinkStoreWriteRequest(
                        List.of(
                                new ZLinkStoreVersionCondition(
                                        markerKey(marker.authority()), version)),
                        List.of(stamped.put()));
        return provider.write(request, cancellation)
                .thenApply(result -> result instanceof ZLinkStoreWriteApplied);
    }

    CompletionStage<Void> requireVisible(String authority, ZLinkStoreCancellation cancellation) {
        return provider.read(markerKey(authority), cancellation)
                .thenAccept(
                        result -> {
                            if (result instanceof ZLinkStoreReadFound)
                                throw ZLinkAuthoritySnapshot.unreadable(authority, null);
                        });
    }

    /**
     * Include dependencies as well as mutations: an aggregate can commit by changing its root
     * alone.
     */
    CompletionStage<ZLinkStoreWriteRequest> fence(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        var keys = dependencies(request);
        if (keys.isEmpty()) return CompletableFuture.completedFuture(request);
        if (keys.size() > 1) return guardAuthorities(request, keys, cancellation);
        var conditions = new ArrayList<>(request.conditions());
        conditions.add(new ZLinkStoreMissingCondition(markerKey(keys.iterator().next())));
        return CompletableFuture.completedFuture(
                new ZLinkStoreWriteRequest(conditions, request.mutations()));
    }

    private static Set<String> dependencies(ZLinkStoreWriteRequest request) {
        Set<String> keys = new HashSet<>();
        for (var condition : request.conditions())
            for (var key : condition.keys()) addAuthority(keys, key);
        for (var mutation : request.mutations()) addAuthority(keys, mutation.key());
        return keys;
    }

    private static void addAuthority(Set<String> keys, ZLinkStoreKey key) {
        if (key.value().startsWith("authority\0"))
            keys.add(ZLinkProviderAuthorityRepository.decodeAuthorityKey(key));
    }

    /**
     * Read the revision before opening the scan. A concurrent change invalidates the whole result.
     */
    private CompletionStage<Snapshot> snapshot(ZLinkStoreCancellation cancellation) {
        var prior = Set.copyOf(unconfirmed.keySet());
        return revision(cancellation)
                .thenCompose(
                        revision -> {
                            var markers = new ArrayList<Marker>();
                            return scanRows(
                                            PREFIX + "\0",
                                            null,
                                            item -> {
                                                markers.add(Marker.read(item.key(), item.value()));
                                                return markers.size()
                                                        <= ZLinkLocationStoreLimits
                                                                .MAXIMUM_BATCH_KEYS;
                                            },
                                            cancellation)
                                    .thenApply(
                                            complete -> {
                                                if (!complete)
                                                    throw new IllegalStateException(
                                                            "Cannot confirm the complete authority isolation set");
                                                // A peer may already have ended the isolation.
                                                for (var marker : prior)
                                                    if (!markers.contains(marker))
                                                        unconfirmed.remove(marker);
                                                return new Snapshot(revision, markers);
                                            });
                        });
    }

    private record Snapshot(Revision revision, List<Marker> markers) {
        Set<String> keys() {
            return markers.stream()
                    .map(Marker::authority)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
        }

        ZLinkStoreWriteRequest guard(
                ZLinkStoreWriteRequest request, List<ZLinkStoreMutation> mutations) {
            var conditions = new ArrayList<>(request.conditions());
            conditions.add(revision.condition());
            return new ZLinkStoreWriteRequest(conditions, mutations);
        }
    }

    /** The lease and its acknowledgments become visible in one conditional write. */
    CompletionStage<ZLinkStoreWriteResult> writeLease(
            ZLinkStoreWriteRequest request,
            ZLinkLocationOwnerToken token,
            Function<Set<String>, CompletionStage<Void>> discard,
            ZLinkStoreCancellation cancellation) {
        return snapshot(cancellation)
                .thenCompose(
                        snapshot ->
                                discard.apply(snapshot.keys())
                                        .thenCompose(
                                                ignored -> {
                                                    var mutations =
                                                            new ArrayList<>(request.mutations());
                                                    for (var marker : snapshot.markers())
                                                        mutations.add(marker.acknowledge(token));
                                                    var batch = snapshot.guard(request, mutations);
                                                    if (ZLinkLocationStoreLimits.batchLimit(batch)
                                                            != ZLinkLocationStoreLimits.BatchLimit
                                                                    .WITHIN_LIMITS)
                                                        throw new IllegalStateException(
                                                                "Authority isolation exceeds the lease batch limit");
                                                    return provider.write(batch, cancellation);
                                                }));
    }

    /** A lost claim reply can establish a deadline only if the same lease and ACKs still hold. */
    CompletionStage<Void> confirmLease(
            ZLinkStoreKey key,
            ZLinkStoreVersion version,
            ZLinkLocationOwnerToken token,
            Function<Set<String>, CompletionStage<Void>> discard,
            ZLinkStoreCancellation cancellation) {
        return snapshot(cancellation)
                .thenCompose(
                        snapshot ->
                                discard.apply(snapshot.keys())
                                        .thenCompose(
                                                ignored -> {
                                                    List<ZLinkStoreCondition> conditions =
                                                            new ArrayList<>();
                                                    conditions.add(
                                                            new ZLinkStoreVersionCondition(
                                                                    key, version));
                                                    conditions.add(snapshot.revision().condition());
                                                    for (var marker : snapshot.markers()) {
                                                        var ack = marker.acknowledge(token);
                                                        conditions.add(
                                                                new ZLinkStoreValueCondition(
                                                                        ack.key(), ack.bytes()));
                                                    }
                                                    return provider.write(
                                                                    new ZLinkStoreWriteRequest(
                                                                            conditions, List.of()),
                                                                    cancellation)
                                                            .thenAccept(
                                                                    result -> {
                                                                        if (!(result
                                                                                instanceof
                                                                                ZLinkStoreWriteApplied))
                                                                            throw new IllegalStateException(
                                                                                    "Cannot confirm owner lease acknowledgments");
                                                                    });
                                                }));
    }

    /** A large aggregate cannot carry one independent condition per participant. */
    CompletionStage<ZLinkStoreWriteRequest> guardAggregate(
            ZLinkStoreWriteRequest request,
            java.util.stream.Stream<String> authorities,
            ZLinkStoreCancellation cancellation) {
        var keys = dependencies(request);
        authorities.forEach(keys::add);
        return guardAuthorities(request, keys, cancellation);
    }

    private CompletionStage<ZLinkStoreWriteRequest> guardAuthorities(
            ZLinkStoreWriteRequest request, Set<String> keys, ZLinkStoreCancellation cancellation) {
        return snapshot(cancellation)
                .thenApply(
                        snapshot -> {
                            for (var marker : snapshot.markers()) {
                                if (keys.contains(marker.authority()))
                                    throw ZLinkAuthoritySnapshot.unreadable(
                                            marker.authority(), null);
                            }
                            return snapshot.guard(request, request.mutations());
                        });
    }

    record Cleanup(List<ZLinkStoreCondition> conditions, List<ZLinkStoreMutation> mutations) {}

    CompletionStage<Boolean> end(
            String authority,
            Duration minimumAge,
            ZLinkOwnerLeaseWaitTracker wait,
            ZLinkStoreCancellation cancellation,
            Function<ZLinkStoreValue, CompletionStage<Cleanup>> cleanup) {
        var key = markerKey(authority);
        return provider.read(key, cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found))
                                return CompletableFuture.completedFuture(true);
                            var marker = Marker.read(key, found.value());
                            if (marker.isolatedAt() == null)
                                return stamp(
                                                marker,
                                                found.value().version(),
                                                found.value().storeNow(),
                                                cancellation)
                                        .thenApply(ignored -> false);
                            if (found.value()
                                    .storeNow()
                                    .isBefore(marker.isolatedAt().plus(minimumAge)))
                                return CompletableFuture.completedFuture(false);
                            ZLinkAuthoritySnapshot.reportUnreadable(authority, null);
                            // Only a complete scan begun after q + interval + TTL can exclude
                            // expired holders.
                            return snapshot(cancellation)
                                    .thenCompose(
                                            snapshot -> {
                                                if (!snapshot.markers().contains(marker))
                                                    return CompletableFuture.completedFuture(false);
                                                return cleanupPlan(marker, cleanup, cancellation)
                                                        .thenCompose(
                                                                plan ->
                                                                        delete(
                                                                                snapshot.revision(),
                                                                                marker,
                                                                                found.value()
                                                                                        .version(),
                                                                                plan,
                                                                                wait,
                                                                                cancellation));
                                            });
                        });
    }

    private CompletionStage<Cleanup> cleanupPlan(
            Marker marker,
            Function<ZLinkStoreValue, CompletionStage<Cleanup>> cleanup,
            ZLinkStoreCancellation cancellation) {
        var row = ZLinkAuthorityKeyCodec.storeKey(marker.authority());
        return provider.read(row, cancellation)
                .thenCompose(
                        raw -> {
                            if (!(raw instanceof ZLinkStoreReadFound broken)
                                    || !marker.version().equals(broken.value().version()))
                                return CompletableFuture.completedFuture(null);
                            return cleanup.apply(broken.value());
                        });
    }

    private CompletionStage<Boolean> delete(
            Revision revision,
            Marker marker,
            ZLinkStoreVersion markerVersion,
            Cleanup plan,
            ZLinkOwnerLeaseWaitTracker wait,
            ZLinkStoreCancellation cancellation) {
        if (plan == null) return CompletableFuture.completedFuture(false);
        var row = ZLinkAuthorityKeyCodec.storeKey(marker.authority());
        var key = markerKey(marker.authority());
        var conditions = new ArrayList<>(plan.conditions());
        conditions.add(new ZLinkStoreVersionCondition(row, marker.version()));
        conditions.add(new ZLinkStoreVersionCondition(key, markerVersion));
        conditions.add(revision.condition());
        var mutations = new ArrayList<>(plan.mutations());
        mutations.add(new ZLinkStoreDelete(row));
        mutations.add(new ZLinkStoreDelete(key));
        mutations.add(revision.advance());
        return guardHolders(marker, wait, conditions, mutations, cancellation)
                .thenCompose(
                        eligible -> {
                            if (!eligible) return CompletableFuture.completedFuture(false);
                            var batch = new ZLinkStoreWriteRequest(conditions, mutations);
                            if (ZLinkLocationStoreLimits.batchLimit(batch)
                                    != ZLinkLocationStoreLimits.BatchLimit.WITHIN_LIMITS)
                                return CompletableFuture.completedFuture(false);
                            return provider.write(batch, cancellation)
                                    .thenApply(
                                            result -> {
                                                if (!(result instanceof ZLinkStoreWriteApplied))
                                                    return false;
                                                unconfirmed.remove(marker);
                                                return true;
                                            });
                        });
    }

    private CompletionStage<Boolean> guardHolders(
            Marker marker,
            ZLinkOwnerLeaseWaitTracker wait,
            List<ZLinkStoreCondition> conditions,
            List<ZLinkStoreMutation> mutations,
            ZLinkStoreCancellation cancellation) {
        var acknowledged = new HashSet<ZLinkLocationOwnerToken>();
        var live = new HashMap<String, ZLinkLocationOwnerToken>();
        var id = ZLinkAuthorityKeyCodec.decode(marker.authority());
        var prefix =
                ZLinkOpaqueRecordKey.of(PREFIX + "-ack", id.kind(), id.id(), marker.generation())
                                .value()
                        + "\0";
        return scanRows(
                        prefix,
                        null,
                        item -> {
                            var json = parse(item.value());
                            var token =
                                    new ZLinkLocationOwnerToken(
                                            field(json, "ownerId"),
                                            Long.parseUnsignedLong(field(json, "leaseGeneration")));
                            var ack = marker.acknowledge(token);
                            if (!item.key().equals(ack.key())
                                    || !java.util.Arrays.equals(item.value().bytes(), ack.bytes()))
                                return false;
                            acknowledged.add(token);
                            conditions.add(
                                    new ZLinkStoreValueCondition(item.key(), item.value().bytes()));
                            mutations.add(new ZLinkStoreDelete(item.key()));
                            return acknowledged.size()
                                    <= ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS;
                        },
                        cancellation)
                .thenCompose(
                        valid -> {
                            if (!valid) return CompletableFuture.completedFuture(false);
                            return scanRows(
                                    "owner-lease\0",
                                    null,
                                    item -> {
                                        var lease =
                                                ZLinkOwnerLeaseRecordCodec.decode(
                                                        item.value().bytes());
                                        var token =
                                                new ZLinkLocationOwnerToken(
                                                        lease.ownerId(), lease.leaseGeneration());
                                        if (!ZLinkOwnerLeaseRecordCodec.key(lease.ownerId())
                                                .equals(item.key())) return false;
                                        live.put(token.ownerId(), token);
                                        return live.size()
                                                <= ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS;
                                    },
                                    cancellation);
                        })
                .thenCompose(
                        complete ->
                                complete
                                        ? guardUnconfirmed(
                                                marker,
                                                wait,
                                                live,
                                                acknowledged,
                                                conditions,
                                                cancellation)
                                        : CompletableFuture.completedFuture(false));
    }

    private CompletionStage<Boolean> guardUnconfirmed(
            Marker marker,
            ZLinkOwnerLeaseWaitTracker wait,
            Map<String, ZLinkLocationOwnerToken> live,
            Set<ZLinkLocationOwnerToken> acknowledged,
            List<ZLinkStoreCondition> conditions,
            ZLinkStoreCancellation cancellation) {
        boolean complete = true;
        for (var lease : live.values()) {
            if (acknowledged.contains(lease)) {
                conditions.add(
                        ZLinkOwnerLeaseRecordCodec.valueCondition(
                                lease.ownerId(), lease.leaseGeneration()));
            } else {
                unconfirmed
                        .computeIfAbsent(marker, ignored -> ConcurrentHashMap.newKeySet())
                        .add(lease);
                complete = false;
            }
        }
        var pending = unconfirmed.get(marker);
        if (pending == null) return CompletableFuture.completedFuture(complete);
        var checked = new HashSet<String>();
        CompletionStage<Boolean> ready = CompletableFuture.completedFuture(complete);
        for (var token : pending) {
            var replacement = live.get(token.ownerId());
            if (acknowledged.contains(token) || token.equals(replacement)) continue;
            var key = ZLinkOwnerLeaseRecordCodec.key(token.ownerId());
            if (replacement == null && checked.add(token.ownerId()))
                conditions.add(new ZLinkStoreMissingCondition(key));
            ready =
                    ready.thenCompose(
                            previous ->
                                    provider.read(key, cancellation)
                                            .thenApply(
                                                    exact ->
                                                            invalidAfterWait(
                                                                            exact,
                                                                            token,
                                                                            replacement,
                                                                            wait)
                                                                    && previous));
        }
        return ready;
    }

    private static boolean invalidAfterWait(
            ZLinkStoreReadResult exact,
            ZLinkLocationOwnerToken old,
            ZLinkLocationOwnerToken replacement,
            ZLinkOwnerLeaseWaitTracker wait) {
        // The final batch holds Missing or the replacement lease's exact value condition.
        boolean confirmed =
                replacement == null
                        ? exact instanceof ZLinkStoreReadMissing
                        : ZLinkProviderOwnerLeaseRepository.isLive(
                                exact, replacement.ownerId(), replacement.leaseGeneration());
        return confirmed && !wait.shouldWait(old);
    }

    private CompletionStage<Boolean> scanRows(
            String prefix,
            ZLinkStoreScanCursor cursor,
            java.util.function.Predicate<ZLinkStoreScanItem> accept,
            ZLinkStoreCancellation cancellation) {
        return provider.scan(
                        new ZLinkStoreScanRequest(
                                prefix, cursor, ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (!(result instanceof ZLinkStoreScanPageResult page))
                                return CompletableFuture.completedFuture(false);
                            for (var item : page.value().items())
                                if (!accept.test(item))
                                    return CompletableFuture.completedFuture(false);
                            var next = page.value().nextCursor();
                            return next == null
                                    ? CompletableFuture.completedFuture(true)
                                    : scanRows(prefix, next, accept, cancellation);
                        });
    }

    private CompletionStage<Revision> revision(ZLinkStoreCancellation cancellation) {
        return provider.read(REVISION, cancellation)
                .thenApply(
                        raw -> {
                            if (raw instanceof ZLinkStoreReadMissing)
                                return new Revision(new ZLinkStoreMissingCondition(REVISION), 0);
                            var value = ((ZLinkStoreReadFound) raw).value();
                            var text = field(parse(value), "revision");
                            long revision = Long.parseUnsignedLong(text);
                            if (!Long.toUnsignedString(revision).equals(text)) throw malformed();
                            return new Revision(
                                    new ZLinkStoreVersionCondition(REVISION, value.version()),
                                    revision);
                        });
    }

    private record Revision(ZLinkStoreCondition condition, long number) {
        ZLinkStorePut advance() {
            if (number == -1L)
                throw new IllegalStateException("Authority isolation revision exhausted");
            return new ZLinkStorePut(
                    REVISION,
                    encode(record().put("revision", Long.toUnsignedString(number + 1))),
                    null);
        }
    }

    private record Marker(
            String authority, String generation, ZLinkStoreVersion version, Instant isolatedAt) {
        static Marker read(ZLinkStoreKey key, ZLinkStoreValue value) {
            var json = parse(value);
            var id = field(json, "id");
            String authority =
                    switch (field(json, "kind")) {
                        case "actor" -> ZLinkAuthorityKeyCodec.actor(id);
                        case "spot" -> ZLinkAuthorityKeyCodec.spot(id);
                        default -> throw malformed();
                    };
            var generation = field(json, "isolationGeneration");
            var at = json.path("isolatedAtStoreMs");
            if (!markerKey(authority).equals(key)
                    || !generation.matches("[0-9a-f]{32}")
                    || !at.isNull()
                            && (!at.isIntegralNumber()
                                    || !at.canConvertToLong()
                                    || at.longValue() < 0)) throw malformed();
            return new Marker(
                    authority,
                    generation,
                    new ZLinkStoreVersion(field(json, "brokenRawVersion")),
                    at.isNull() ? null : Instant.ofEpochMilli(at.longValue()));
        }

        ZLinkStorePut put() {
            var id = ZLinkAuthorityKeyCodec.decode(authority);
            var json =
                    record().put("kind", id.kind())
                            .put("id", id.id())
                            .put("isolationGeneration", generation)
                            .put("brokenRawVersion", version.value());
            if (isolatedAt == null) json.putNull("isolatedAtStoreMs");
            else json.put("isolatedAtStoreMs", isolatedAt.toEpochMilli());
            return new ZLinkStorePut(markerKey(authority), encode(json), null);
        }

        ZLinkStorePut acknowledge(ZLinkLocationOwnerToken owner) {
            var id = ZLinkAuthorityKeyCodec.decode(authority);
            var lease = Long.toUnsignedString(owner.leaseGeneration());
            var key =
                    ZLinkOpaqueRecordKey.of(
                            PREFIX + "-ack",
                            id.kind(),
                            id.id(),
                            generation,
                            owner.ownerId(),
                            lease);
            var json =
                    record().put("isolationGeneration", generation)
                            .put("brokenRawVersion", version.value())
                            .put("ownerId", owner.ownerId())
                            .put("leaseGeneration", lease);
            return new ZLinkStorePut(key, encode(json), null);
        }
    }

    private static IllegalStateException malformed() {
        return new IllegalStateException("Invalid authority isolation record");
    }

    private static String field(JsonNode json, String name) {
        var field = json.path(name);
        if (!field.isTextual() || field.textValue().isEmpty()) throw malformed();
        return field.textValue();
    }

    private static JsonNode parse(ZLinkStoreValue value) {
        try {
            var json = JSON.readTree(value.bytes());
            if (!json.path("recordVersion").isInt() || json.path("recordVersion").intValue() != 1)
                throw malformed();
            return json;
        } catch (IOException invalid) {
            throw new IllegalStateException("Cannot decode authority isolation record", invalid);
        }
    }

    private static ObjectNode record() {
        return JSON.createObjectNode().put("recordVersion", 1);
    }

    private static byte[] encode(ObjectNode json) {
        try {
            return JSON.writeValueAsBytes(json);
        } catch (JsonProcessingException invalid) {
            throw new IllegalStateException("Cannot encode authority isolation record", invalid);
        }
    }
}
