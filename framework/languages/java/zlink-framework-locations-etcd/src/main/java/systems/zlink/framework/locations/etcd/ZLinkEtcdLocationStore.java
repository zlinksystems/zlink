package systems.zlink.framework.locations.etcd;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAXIMUM_ENCODED_BATCH_BYTES;

import com.google.protobuf.ByteString;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.etcd.internal.proto.etcdserverpb.Rpc.*;
import systems.zlink.framework.locations.etcd.internal.proto.mvccpb.Kv.KeyValue;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;

public final class ZLinkEtcdLocationStore implements ZLinkLocationStore, AutoCloseable {
    private final EtcdClient client;
    private final String namespace;
    private final ByteString clock;
    private final EtcdCursor cursors = new EtcdCursor();
    private final ScheduledThreadPoolExecutor scheduler =
            new ScheduledThreadPoolExecutor(
                    1,
                    runnable -> {
                        Thread thread = new Thread(runnable, "zlink-etcd-cancellation");
                        thread.setDaemon(true);
                        return thread;
                    });
    private final Object lifetime = new Object();
    private int active;
    private boolean closing;
    private final CompletableFuture<Void> closed = new CompletableFuture<>();
    private final EtcdSharedWrites sharedWrites =
            new EtcdSharedWrites(scheduler, this::runGroup, this::releaseOperations);

    public ZLinkEtcdLocationStore(ZLinkEtcdLocationOptions options) {
        client = new EtcdClient(options, scheduler);
        namespace = options.namespace();
        clock = EtcdEncoding.key(namespace, 'c', ByteString.EMPTY);
        scheduler.setRemoveOnCancelPolicy(true);
    }

    long scheduledCancellationTaskCount() {
        return scheduler.getTaskCount();
    }

    boolean schedulerTerminated() {
        return scheduler.isTerminated() && scheduler.getQueue().isEmpty();
    }

    boolean reconnectTimerActive() {
        return client.reconnectTimerActive();
    }

    boolean reconnectTimerQueued() {
        return client.reconnectTimerQueued();
    }

    ScheduledFuture<?> reconnectTimer() {
        return client.reconnectTimer();
    }

    boolean schedulerQueueEmpty() {
        return scheduler.getQueue().isEmpty();
    }

    void closeClient() {
        client.close();
    }

    private ByteString metadataKey(ByteString key) {
        return EtcdEncoding.key(namespace, 'm', key);
    }

    private ByteString payloadKey(ByteString key) {
        return EtcdEncoding.key(namespace, 'p', key);
    }

    private static RequestOp readKey(ByteString key, long revision) {
        return RequestOp.newBuilder()
                .setRequestRange(RangeRequest.newBuilder().setKey(key).setRevision(revision))
                .build();
    }

    private static KeyValue one(RangeResponse response) {
        if (response.getKvsCount() > 1) throw EtcdEncoding.failure();
        return response.getKvsCount() == 0 ? null : response.getKvs(0);
    }

    private static long storeNow(TxnResponse response) {
        KeyValue value = one(response.getResponses(0).getResponseRange());
        if (value == null) throw EtcdEncoding.failure();
        return EtcdEncoding.decodeClock(value.getValue());
    }

    private static EtcdEncoding.Metadata record(KeyValue metadata, KeyValue payload) {
        if (metadata == null && payload == null) return null;
        if (metadata == null
                || payload == null
                || metadata.getModRevision() != payload.getModRevision())
            throw EtcdEncoding.failure();
        var info = EtcdEncoding.decodeMetadata(metadata.getValue());
        if (info.payloadLength() != payload.getValue().size()) throw EtcdEncoding.failure();
        return info;
    }

    private static ZLinkStoreValue value(
            KeyValue metadata,
            KeyValue payload,
            EtcdEncoding.Metadata info,
            long cluster,
            long now) {
        return new ZLinkStoreValue(
                payload.getValue().toByteArray(),
                new ZLinkStoreVersion(EtcdEncoding.version(cluster, metadata.getModRevision())),
                info.hasExpiry() ? Instant.ofEpochMilli(info.expiresAt()) : null,
                Instant.ofEpochMilli(now));
    }

    private void releaseOperation(EtcdClient.Operation operation) {
        operation.close();
        synchronized (lifetime) {
            active--;
            lifetime.notifyAll();
        }
    }

    private void releaseOperations(List<EtcdClient.Operation> operations) {
        if (operations.isEmpty()) return;
        for (var operation : operations) operation.close();
        synchronized (lifetime) {
            active -= operations.size();
            lifetime.notifyAll();
        }
    }

    private <T> CompletionStage<T> run(
            ZLinkStoreCancellation cancellation,
            Function<EtcdClient.Operation, CompletableFuture<T>> work) {
        synchronized (lifetime) {
            if (closing)
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Location Store is closed."));
            if (cancellation != null && cancellation.isCancellationRequested())
                return CompletableFuture.failedFuture(
                        new CancellationException("Store operation cancelled before I/O."));
            active++;
        }
        EtcdClient.Operation operation =
                new EtcdClient.Operation(client.timeoutNanos, cancellation, scheduler);
        CompletableFuture<T> pending;
        try {
            pending = work.apply(operation);
        } catch (RuntimeException error) {
            pending = CompletableFuture.failedFuture(error);
        }
        CompletableFuture<T> result = new CompletableFuture<>();
        pending.whenComplete(
                (response, error) -> {
                    if (error == null) {
                        try {
                            operation.check();
                        } catch (RuntimeException stopped) {
                            error = stopped;
                        }
                    }
                    releaseOperation(operation);
                    if (error == null) result.complete(response);
                    else result.completeExceptionally(EtcdClient.unwrap(error));
                });
        return result;
    }

    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        return run(
                cancellation,
                operation -> {
                    ByteString bytes =
                            EtcdEncoding.validateKey(key == null ? null : key.value(), false);
                    TxnRequest request =
                            TxnRequest.newBuilder()
                                    .addSuccess(readKey(clock, 0))
                                    .addSuccess(readKey(metadataKey(bytes), 0))
                                    .addSuccess(readKey(payloadKey(bytes), 0))
                                    .build();
                    return client.txn(request, operation)
                            .thenApply(
                                    response -> {
                                        long now = storeNow(response);
                                        KeyValue metadata =
                                                one(response.getResponses(1).getResponseRange());
                                        KeyValue payload =
                                                one(response.getResponses(2).getResponseRange());
                                        var info = record(metadata, payload);
                                        return info == null || info.expired(now)
                                                ? new ZLinkStoreReadMissing(
                                                        Instant.ofEpochMilli(now))
                                                : new ZLinkStoreReadFound(
                                                        value(
                                                                metadata,
                                                                payload,
                                                                info,
                                                                response.getHeader().getClusterId(),
                                                                now));
                                    });
                });
    }

    private static ByteString keyBytes(ZLinkStoreKey key) {
        return EtcdEncoding.validateKey(key == null ? null : key.value(), false);
    }

    private record ValidatedRequest(Set<ZLinkStoreKey> keys, long encodedBytes) {}

    private static ValidatedRequest validate(ZLinkStoreWriteRequest request) {
        if (request == null) throw new IllegalArgumentException("A Store batch is required.");
        Set<ZLinkStoreKey> conditions = new HashSet<>(), mutations = new HashSet<>();
        long size = 0;
        for (var condition : request.conditions()) {
            for (var key : condition.keys()) {
                size += keyBytes(key).size();
                if (!conditions.add(key))
                    throw new IllegalArgumentException("Duplicate condition key.");
            }
            if (condition instanceof ZLinkStoreSumAtMostCondition sum) {
                size += Long.toString(sum.delta()).length() + Long.toString(sum.limit()).length();
            }
            if (condition instanceof ZLinkStoreVersionCondition version) {
                ByteString bytes =
                        EtcdEncoding.utf8(
                                version.expected() == null ? null : version.expected().value());
                if (bytes.isEmpty() || bytes.size() > 4096)
                    throw new IllegalArgumentException("Invalid Store version length.");
                size += bytes.size();
            }
            if (condition instanceof ZLinkStoreValueCondition value) {
                if (value.expected() == null
                        || value.expected().length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES)
                    throw new IllegalArgumentException("Invalid Store value length.");
                size += value.expected().length;
            }
        }
        for (var mutation : request.mutations()) {
            var key = mutation.key();
            size += keyBytes(key).size();
            if (!mutations.add(key)) throw new IllegalArgumentException("Duplicate mutation key.");
            if (mutation instanceof ZLinkStorePut put) {
                byte[] bytes = put.bytes();
                if (bytes.length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES)
                    throw new IllegalArgumentException("Invalid Store value length.");
                EtcdEncoding.retention(put.retention());
                size += bytes.length;
            } else if (mutation instanceof ZLinkStoreAdd add) {
                size += Long.toString(add.delta()).length();
            }
        }
        conditions.addAll(mutations);
        if (conditions.size() > MAXIMUM_BATCH_KEYS || size > MAXIMUM_ENCODED_BATCH_BYTES)
            throw new IllegalArgumentException("Store batch exceeds its bound.");
        return new ValidatedRequest(conditions, size);
    }

    private static Compare exists(ByteString key, boolean exists) {
        return Compare.newBuilder()
                .setKey(key)
                .setTarget(Compare.CompareTarget.CREATE)
                .setResult(exists ? Compare.CompareResult.GREATER : Compare.CompareResult.EQUAL)
                .setCreateRevision(0)
                .build();
    }

    @Override
    public CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        synchronized (lifetime) {
            if (closing)
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Location Store is closed."));
            if (cancellation != null && cancellation.isCancellationRequested())
                return CompletableFuture.failedFuture(
                        new CancellationException("Store operation cancelled before I/O."));
            active++;
        }
        EtcdClient.Operation operation =
                new EtcdClient.Operation(client.timeoutNanos, cancellation, scheduler);
        EtcdSharedWrites.Entry entry;
        try {
            var validated = validate(request);
            entry =
                    new EtcdSharedWrites.Entry(
                            request, validated.keys(), validated.encodedBytes(), operation);
        } catch (RuntimeException error) {
            releaseOperation(operation);
            return CompletableFuture.failedFuture(EtcdClient.unwrap(error));
        }
        if (EtcdSharedWrites.hasAdd(request)) sharedWrites.enqueue(entry);
        else runGroup(List.of(entry));
        return entry.result;
    }

    private static final int MAX_TXN_OPS = 4096;
    // 1091 max etcd key + 14 metadata + protobuf envelope, rounded up.
    private static final long MAX_METADATA_ENTRY_BYTES = 1200L;
    // 1 MiB max value + 1091 max etcd key + protobuf envelope, rounded up.
    private static final long MAX_PAYLOAD_ENTRY_BYTES =
            ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES + 1200L;
    private static final long RESPONSE_HEADER_MARGIN_BYTES = 4096L;

    private record ObservedKey(
            KeyValue metadata, EtcdEncoding.Metadata info, RuntimeException error) {}

    private record ReadPlan(Set<ZLinkStoreKey> decisionKeys, Set<ZLinkStoreKey> eagerPayloadKeys) {
        static ReadPlan forEntries(
                List<EtcdSharedWrites.Entry> entries,
                boolean includeValueConditions,
                Decision previous) {
            Set<ZLinkStoreKey> decisionKeys = new LinkedHashSet<>();
            Set<ZLinkStoreKey> counterCandidates = new LinkedHashSet<>();
            Set<ZLinkStoreKey> valueCandidates = new LinkedHashSet<>();
            for (var entry : entries) {
                for (var condition : entry.request.conditions()) {
                    decisionKeys.addAll(condition.keys());
                    if (condition instanceof ZLinkStoreSumAtMostCondition sum)
                        counterCandidates.addAll(sum.keys());
                    else if (includeValueConditions
                            && condition instanceof ZLinkStoreValueCondition value)
                        valueCandidates.add(value.key());
                }
                for (var mutation : entry.request.mutations()) {
                    if (mutation instanceof ZLinkStoreAdd add) {
                        decisionKeys.add(add.key());
                        counterCandidates.add(add.key());
                    }
                }
            }
            Set<ZLinkStoreKey> eagerPayloadKeys = new LinkedHashSet<>();
            int maxOps = MAX_TXN_OPS - 1 - decisionKeys.size();
            long maxBytes =
                    RESPONSE_HEADER_MARGIN_BYTES + decisionKeys.size() * MAX_METADATA_ENTRY_BYTES;
            for (var key : counterCandidates) {
                if (previous != null) {
                    var prevObs = previous.observations().get(key);
                    if (prevObs != null
                            && prevObs.info() != null
                            && !prevObs.info().expired(previous.now())
                            && prevObs.info().payloadLength() > 19) continue;
                }
                if (eagerPayloadKeys.size() >= maxOps
                        || maxBytes + MAX_PAYLOAD_ENTRY_BYTES
                                > EtcdClient.MAX_RECEIVE_MESSAGE_BYTES) break;
                if (eagerPayloadKeys.add(key)) maxBytes += MAX_PAYLOAD_ENTRY_BYTES;
            }
            for (var key : valueCandidates) {
                if (eagerPayloadKeys.contains(key)) continue;
                if (eagerPayloadKeys.size() >= maxOps
                        || maxBytes + MAX_PAYLOAD_ENTRY_BYTES
                                > EtcdClient.MAX_RECEIVE_MESSAGE_BYTES) break;
                if (eagerPayloadKeys.add(key)) maxBytes += MAX_PAYLOAD_ENTRY_BYTES;
            }
            return new ReadPlan(decisionKeys, eagerPayloadKeys);
        }
    }

    private record Decision(
            long now,
            long cluster,
            long revision,
            Map<ZLinkStoreKey, ObservedKey> observations,
            Map<ZLinkStoreKey, KeyValue> eagerPayloads) {
        boolean live(ZLinkStoreKey key) {
            var observation = observations.get(key);
            return observation != null
                    && observation.info() != null
                    && !observation.info().expired(now);
        }
    }

    private record Outcome(
            EtcdSharedWrites.Entry entry, ZLinkStoreWriteResult result, Throwable failure) {
        boolean accepted() {
            return result == null && failure == null;
        }
    }

    private record Evaluation(
            List<Outcome> outcomes,
            int acceptedCount,
            long minimumExpiry,
            Set<ZLinkStoreKey> comparedKeys,
            List<ZLinkStoreMutation> opaqueMutations,
            Map<ZLinkStoreKey, byte[]> counterOverlay) {}

    private final class WriteGroup {
        private final List<EtcdSharedWrites.Entry> live = new ArrayList<>();
        private final CompletableFuture<Void> done = new CompletableFuture<>();
        private EtcdClient.Operation sharedOp;
        private boolean ownsSharedOp;
        private boolean finished;

        WriteGroup(List<EtcdSharedWrites.Entry> entries) {
            live.addAll(entries);
        }

        CompletableFuture<Void> start() {
            List<EtcdSharedWrites.Entry.Delivery> deliveries = new ArrayList<>();
            List<EtcdSharedWrites.Entry> removed = new ArrayList<>();
            List<EtcdSharedWrites.Entry> current;
            synchronized (this) {
                for (var iterator = live.iterator(); iterator.hasNext(); ) {
                    var entry = iterator.next();
                    if (entry.isStopped()) {
                        iterator.remove();
                        entry.detach();
                        removed.add(entry);
                    }
                }
                current = new ArrayList<>(live);
            }
            if (!removed.isEmpty())
                deliveries.addAll(sharedWrites.claimAndReleaseStopped(removed, false));
            if (current.isEmpty()) {
                done.complete(null);
                EtcdSharedWrites.deliver(deliveries);
                return done;
            }
            if (current.size() == 1) {
                sharedOp = current.get(0).operation;
                ownsSharedOp = false;
            } else {
                long maxRemaining = 0;
                for (var entry : current)
                    maxRemaining =
                            Math.max(
                                    maxRemaining,
                                    entry.operation.deadline.timeRemaining(TimeUnit.NANOSECONDS));
                synchronized (lifetime) {
                    active++;
                }
                sharedOp = new EtcdClient.Operation(maxRemaining, null, scheduler);
                ownsSharedOp = true;
                List<EtcdSharedWrites.Entry> attachRemoved = new ArrayList<>();
                synchronized (this) {
                    for (var iterator = live.iterator(); iterator.hasNext(); ) {
                        var entry = iterator.next();
                        if (!entry.attach(scheduler, () -> onEntryStopped(entry), this)) {
                            iterator.remove();
                            attachRemoved.add(entry);
                        }
                    }
                    current = new ArrayList<>(live);
                }
                if (!attachRemoved.isEmpty())
                    deliveries.addAll(sharedWrites.claimAndReleaseStopped(attachRemoved, false));
                if (current.isEmpty()) {
                    try {
                        finish(List.of(), null, 0, 0, null);
                    } finally {
                        EtcdSharedWrites.deliver(deliveries);
                    }
                    return done;
                }
            }
            try {
                writeAttempt(this, current, sharedOp);
            } finally {
                EtcdSharedWrites.deliver(deliveries);
            }
            return done;
        }

        private void onEntryStopped(EtcdSharedWrites.Entry entry) {
            boolean cancelShared = false;
            synchronized (this) {
                if (finished || !live.remove(entry)) return;
                entry.detach();
                cancelShared = live.isEmpty();
            }
            if (cancelShared && ownsSharedOp) sharedOp.context.cancel(null);
            sharedWrites.failEntriesAsync(List.of(entry), false);
        }

        void detachStopped(
                EtcdSharedWrites.Entry entry, List<EtcdSharedWrites.Entry.Delivery> deliveries) {
            boolean removed;
            synchronized (this) {
                if (finished) return;
                removed = live.remove(entry);
                if (removed) entry.detach();
            }
            if (removed)
                deliveries.addAll(sharedWrites.claimAndReleaseStopped(List.of(entry), false));
        }

        List<EtcdSharedWrites.Entry> snapshotLive(
                List<EtcdSharedWrites.Entry.Delivery> deliveries) {
            List<EtcdSharedWrites.Entry> removed = new ArrayList<>();
            List<EtcdSharedWrites.Entry> current;
            synchronized (this) {
                for (var iterator = live.iterator(); iterator.hasNext(); ) {
                    var entry = iterator.next();
                    if (entry.isStopped()) {
                        iterator.remove();
                        entry.detach();
                        removed.add(entry);
                    }
                }
                current = new ArrayList<>(live);
            }
            if (!removed.isEmpty())
                deliveries.addAll(sharedWrites.claimAndReleaseStopped(removed, false));
            return current;
        }

        void finish(
                List<Outcome> outcomes,
                Throwable groupFailure,
                long cluster,
                long revision,
                Instant now) {
            List<EtcdSharedWrites.Entry> remaining;
            synchronized (this) {
                if (finished) return;
                finished = true;
                remaining = new ArrayList<>(live);
                live.clear();
                for (var entry : remaining) entry.detach();
            }
            List<EtcdSharedWrites.Entry.Delivery> deliveries = new ArrayList<>(remaining.size());
            List<EtcdClient.Operation> opsToClose = new ArrayList<>(remaining.size() + 1);
            if (ownsSharedOp) opsToClose.add(sharedOp);
            if (groupFailure != null) {
                for (var entry : remaining) {
                    var delivery = entry.claim(null, groupFailure);
                    if (delivery != null) {
                        opsToClose.add(entry.operation);
                        deliveries.add(delivery);
                    }
                }
            } else if (outcomes != null && !outcomes.isEmpty()) {
                Set<EtcdSharedWrites.Entry> liveSet = new HashSet<>(remaining);
                for (var outcome : outcomes) {
                    var entry = outcome.entry();
                    if (!liveSet.contains(entry)) continue;
                    var delivery =
                            outcome.failure() != null
                                    ? entry.claim(null, outcome.failure())
                                    : entry.claim(
                                            outcome.result() != null
                                                    ? outcome.result()
                                                    : applied(
                                                            entry.request.mutations(),
                                                            now,
                                                            cluster,
                                                            revision),
                                            null);
                    if (delivery != null) {
                        opsToClose.add(entry.operation);
                        deliveries.add(delivery);
                    }
                }
            }
            // Release all operations and active counts before running any caller callback.
            releaseOperations(opsToClose);
            done.complete(null);
            EtcdSharedWrites.deliver(deliveries);
        }

        void failRemaining(Throwable error) {
            finish(null, EtcdClient.unwrap(error), 0, 0, null);
        }
    }

    private CompletableFuture<Void> runGroup(List<EtcdSharedWrites.Entry> entries) {
        return new WriteGroup(entries).start();
    }

    private void writeAttempt(
            WriteGroup group,
            List<EtcdSharedWrites.Entry> entries,
            EtcdClient.Operation operation) {
        List<EtcdSharedWrites.Entry.Delivery> deliveries =
                group.ownsSharedOp ? new ArrayList<>() : List.of();
        try {
            operation.check();
            List<EtcdSharedWrites.Entry> current =
                    group.ownsSharedOp ? group.snapshotLive(deliveries) : entries;
            if (current.isEmpty()) {
                group.finish(List.of(), null, 0, 0, null);
                return;
            }
            decide(current, operation)
                    .whenComplete(
                            (decision, error) -> {
                                if (error != null) {
                                    group.failRemaining(error);
                                    return;
                                }
                                readPayloads(group, current, decision, operation);
                            });
        } catch (RuntimeException error) {
            group.failRemaining(error);
        } finally {
            if (!deliveries.isEmpty()) EtcdSharedWrites.deliver(deliveries);
        }
    }

    private void appendDecisionReads(TxnRequest.Builder txn, ReadPlan plan, boolean failure) {
        if (failure) {
            txn.addFailure(readKey(clock, 0));
            for (var key : plan.decisionKeys())
                txn.addFailure(readKey(metadataKey(keyBytes(key)), 0));
            for (var key : plan.eagerPayloadKeys())
                txn.addFailure(readKey(payloadKey(keyBytes(key)), 0));
        } else {
            txn.addSuccess(readKey(clock, 0));
            for (var key : plan.decisionKeys())
                txn.addSuccess(readKey(metadataKey(keyBytes(key)), 0));
            for (var key : plan.eagerPayloadKeys())
                txn.addSuccess(readKey(payloadKey(keyBytes(key)), 0));
        }
    }

    private static Decision parseDecision(ReadPlan plan, TxnResponse observed) {
        int expected = 1 + plan.decisionKeys().size() + plan.eagerPayloadKeys().size();
        if (observed.getResponsesCount() != expected) throw EtcdEncoding.failure();
        long now = storeNow(observed);
        Map<ZLinkStoreKey, ObservedKey> observations = new LinkedHashMap<>();
        int i = 1;
        for (var key : plan.decisionKeys()) {
            var metadata = one(observed.getResponses(i++).getResponseRange());
            EtcdEncoding.Metadata info = null;
            RuntimeException decodeError = null;
            if (metadata != null) {
                try {
                    info = EtcdEncoding.decodeMetadata(metadata.getValue());
                } catch (RuntimeException error) {
                    decodeError = error;
                }
            }
            observations.put(key, new ObservedKey(metadata, info, decodeError));
        }
        Map<ZLinkStoreKey, KeyValue> eagerPayloads = new HashMap<>();
        for (var key : plan.eagerPayloadKeys()) {
            eagerPayloads.put(key, one(observed.getResponses(i++).getResponseRange()));
        }
        return new Decision(
                now,
                observed.getHeader().getClusterId(),
                observed.getHeader().getRevision(),
                observations,
                eagerPayloads);
    }

    private CompletableFuture<Decision> decide(
            List<EtcdSharedWrites.Entry> entries, EtcdClient.Operation operation) {
        ReadPlan plan = ReadPlan.forEntries(entries, false, null);
        TxnRequest.Builder decision = TxnRequest.newBuilder();
        appendDecisionReads(decision, plan, false);
        return client.txn(decision.build(), operation)
                .thenApply(observed -> parseDecision(plan, observed));
    }

    private static Set<ZLinkStoreKey> entryPayloadKeys(
            ZLinkStoreWriteRequest request, Decision decision) {
        Set<ZLinkStoreKey> counters = new LinkedHashSet<>();
        Set<ZLinkStoreKey> keys = new LinkedHashSet<>();
        for (var condition : request.conditions()) {
            if (condition instanceof ZLinkStoreSumAtMostCondition sum) counters.addAll(sum.keys());
            if (condition instanceof ZLinkStoreValueCondition value
                    && decision.live(value.key())
                    && decision.observations().get(value.key()).info().payloadLength()
                            == value.expected().length) keys.add(value.key());
        }
        for (var mutation : request.mutations())
            if (mutation instanceof ZLinkStoreAdd add) counters.add(add.key());

        // Only a canonical Int64 can be a counter. Oversize opaque payloads need no fetch.
        for (var key : counters)
            if (decision.live(key) && decision.observations().get(key).info().payloadLength() <= 19)
                keys.add(key);
        return keys;
    }

    private void readPayloads(
            WriteGroup group,
            List<EtcdSharedWrites.Entry> entries,
            Decision decision,
            EtcdClient.Operation operation) {
        List<EtcdSharedWrites.Entry.Delivery> deliveries =
                group.ownsSharedOp ? new ArrayList<>() : List.of();
        try {
            List<EtcdSharedWrites.Entry> current =
                    group.ownsSharedOp ? group.snapshotLive(deliveries) : entries;
            if (current.isEmpty()) {
                group.finish(List.of(), null, 0, 0, null);
                return;
            }
            Map<EtcdSharedWrites.Entry, Set<ZLinkStoreKey>> perEntryKeys = new IdentityHashMap<>();
            Set<ZLinkStoreKey> allKeys = new LinkedHashSet<>();
            List<ZLinkStoreKey> missingKeys = new ArrayList<>();
            for (var entry : current) {
                var keys = entryPayloadKeys(entry.request, decision);
                perEntryKeys.put(entry, keys);
                allKeys.addAll(keys);
            }
            for (var key : allKeys) {
                if (!decision.eagerPayloads().containsKey(key)) missingKeys.add(key);
            }

            if (missingKeys.isEmpty()) {
                completePayloadRead(
                        group, current, decision, perEntryKeys, allKeys, null, operation);
                return;
            }

            var payloadRequest = TxnRequest.newBuilder();
            for (var key : missingKeys)
                payloadRequest.addSuccess(readKey(payloadKey(keyBytes(key)), decision.revision()));

            client.txn(payloadRequest.build(), operation)
                    .whenComplete(
                            (response, error) -> {
                                if (error != null) {
                                    if (EtcdClient.unwrap(error)
                                                    instanceof EtcdClient.CallFailure failure
                                            && failure.kind == EtcdClient.ErrorKind.COMPACTION)
                                        writeAttempt(group, current, operation);
                                    else group.failRemaining(error);
                                    return;
                                }
                                completePayloadRead(
                                        group,
                                        current,
                                        decision,
                                        perEntryKeys,
                                        allKeys,
                                        response,
                                        operation);
                            });
        } catch (RuntimeException error) {
            group.failRemaining(error);
        } finally {
            if (!deliveries.isEmpty()) EtcdSharedWrites.deliver(deliveries);
        }
    }

    private void completePayloadRead(
            WriteGroup group,
            List<EtcdSharedWrites.Entry> current,
            Decision decision,
            Map<EtcdSharedWrites.Entry, Set<ZLinkStoreKey>> perEntryKeys,
            Set<ZLinkStoreKey> allKeys,
            TxnResponse response,
            EtcdClient.Operation operation) {
        try {
            Map<ZLinkStoreKey, byte[]> values = new HashMap<>();
            Map<ZLinkStoreKey, RuntimeException> payloadErrors = new HashMap<>();
            int i = 0;
            for (var key : allKeys) {
                KeyValue payload =
                        decision.eagerPayloads().containsKey(key)
                                ? decision.eagerPayloads().get(key)
                                : one(response.getResponses(i++).getResponseRange());
                try {
                    record(decision.observations().get(key).metadata(), payload);
                    values.put(key, payload.getValue().toByteArray());
                } catch (RuntimeException corrupt) {
                    payloadErrors.put(key, corrupt);
                }
            }
            evaluateAndApply(
                    group, current, decision, perEntryKeys, values, payloadErrors, operation);
        } catch (RuntimeException error) {
            group.failRemaining(error);
        }
    }

    private static boolean hasDroppedAccepted(
            Evaluation evaluation, Set<EtcdSharedWrites.Entry> continuing) {
        for (var outcome : evaluation.outcomes()) {
            if (outcome.accepted() && !continuing.contains(outcome.entry())) return true;
        }
        return false;
    }

    private void evaluateAndApply(
            WriteGroup group,
            List<EtcdSharedWrites.Entry> entries,
            Decision decision,
            Map<EtcdSharedWrites.Entry, Set<ZLinkStoreKey>> perEntryKeys,
            Map<ZLinkStoreKey, byte[]> values,
            Map<ZLinkStoreKey, RuntimeException> payloadErrors,
            EtcdClient.Operation operation) {
        evaluateAndApply(
                group, entries, decision, perEntryKeys, values, payloadErrors, operation, false);
    }

    private void evaluateAndApply(
            WriteGroup group,
            List<EtcdSharedWrites.Entry> entries,
            Decision decision,
            Map<EtcdSharedWrites.Entry, Set<ZLinkStoreKey>> perEntryKeys,
            Map<ZLinkStoreKey, byte[]> values,
            Map<ZLinkStoreKey, RuntimeException> payloadErrors,
            EtcdClient.Operation operation,
            boolean authRetried) {
        List<EtcdSharedWrites.Entry.Delivery> deliveries =
                group.ownsSharedOp ? new ArrayList<>() : List.of();
        try {
            operation.check();
            List<EtcdSharedWrites.Entry> current =
                    group.ownsSharedOp ? group.snapshotLive(deliveries) : new ArrayList<>(entries);
            Evaluation evaluation;
            while (true) {
                if (current.isEmpty()) {
                    group.finish(List.of(), null, 0, 0, null);
                    return;
                }
                evaluation = evaluate(current, decision, perEntryKeys, values, payloadErrors);
                if (evaluation.acceptedCount() == 0) {
                    group.finish(
                            evaluation.outcomes(),
                            null,
                            0,
                            0,
                            Instant.ofEpochMilli(decision.now()));
                    return;
                }
                if (!group.ownsSharedOp) break;
                List<EtcdSharedWrites.Entry> next = group.snapshotLive(deliveries);
                if (hasDroppedAccepted(evaluation, new HashSet<>(next))) {
                    current = next;
                    continue;
                }
                for (var entry : next) {
                    try {
                        entry.operation.start();
                    } catch (RuntimeException failed) {
                        group.detachStopped(entry, deliveries);
                    }
                }
                // The request is fixed by this snapshot; a write stopped earlier is not in it.
                current = group.snapshotLive(deliveries);
                if (!hasDroppedAccepted(evaluation, new HashSet<>(current))) break;
            }
            List<EtcdSharedWrites.Entry> appliedEntries = current;
            Evaluation appliedEval = evaluation;
            ReadPlan retryPlan = ReadPlan.forEntries(appliedEntries, true, decision);
            TxnRequest applyTxn =
                    applyRequest(
                            appliedEval.opaqueMutations(),
                            appliedEval.counterOverlay(),
                            appliedEval.comparedKeys(),
                            decision,
                            appliedEval.minimumExpiry(),
                            retryPlan);
            client.txnWithoutAuthRetry(applyTxn, operation)
                    .whenComplete(
                            (responseApplied, error) -> {
                                if (error != null) {
                                    Throwable cause = EtcdClient.unwrap(error);
                                    if (!authRetried
                                            && client.hasCredentials()
                                            && cause instanceof EtcdClient.CallFailure failure
                                            && failure.kind == EtcdClient.ErrorKind.AUTH) {
                                        try {
                                            client.authenticate(operation)
                                                    .whenComplete(
                                                            (ignored, authError) -> {
                                                                if (authError != null) {
                                                                    group.failRemaining(authError);
                                                                    return;
                                                                }
                                                                evaluateAndApply(
                                                                        group,
                                                                        appliedEntries,
                                                                        decision,
                                                                        perEntryKeys,
                                                                        values,
                                                                        payloadErrors,
                                                                        operation,
                                                                        true);
                                                            });
                                        } catch (RuntimeException authError) {
                                            group.failRemaining(authError);
                                        }
                                        return;
                                    }
                                    group.failRemaining(error);
                                    return;
                                }
                                if (responseApplied.getSucceeded()) {
                                    group.finish(
                                            appliedEval.outcomes(),
                                            null,
                                            responseApplied.getHeader().getClusterId(),
                                            responseApplied.getHeader().getRevision(),
                                            Instant.ofEpochMilli(decision.now()));
                                } else {
                                    try {
                                        operation.check();
                                        Decision retryDecision =
                                                parseDecision(retryPlan, responseApplied);
                                        readPayloads(
                                                group, appliedEntries, retryDecision, operation);
                                    } catch (RuntimeException retryError) {
                                        group.failRemaining(retryError);
                                    }
                                }
                            });
        } catch (RuntimeException error) {
            group.failRemaining(error);
        } finally {
            if (!deliveries.isEmpty()) EtcdSharedWrites.deliver(deliveries);
        }
    }

    private static RuntimeException entryError(
            ZLinkStoreWriteRequest request,
            Set<ZLinkStoreKey> entryPayloads,
            Decision decision,
            Map<ZLinkStoreKey, RuntimeException> payloadErrors) {
        for (var condition : request.conditions()) {
            for (var key : condition.keys()) {
                var obs = decision.observations().get(key);
                if (obs != null && obs.error() != null) return obs.error();
            }
        }
        for (var mutation : request.mutations()) {
            if (mutation instanceof ZLinkStoreAdd add) {
                var obs = decision.observations().get(add.key());
                if (obs != null && obs.error() != null) return obs.error();
            }
        }
        for (var key : entryPayloads) {
            var error = payloadErrors.get(key);
            if (error != null) return error;
        }
        return null;
    }

    private static void addDecisionKeys(Set<ZLinkStoreKey> target, ZLinkStoreWriteRequest request) {
        for (var condition : request.conditions()) target.addAll(condition.keys());
        for (var mutation : request.mutations())
            if (mutation instanceof ZLinkStoreAdd add) target.add(add.key());
    }

    private static Evaluation evaluate(
            List<EtcdSharedWrites.Entry> entries,
            Decision decision,
            Map<EtcdSharedWrites.Entry, Set<ZLinkStoreKey>> perEntryKeys,
            Map<ZLinkStoreKey, byte[]> values,
            Map<ZLinkStoreKey, RuntimeException> payloadErrors) {
        Instant now = Instant.ofEpochMilli(decision.now());
        Map<ZLinkStoreKey, byte[]> counterOverlay = new HashMap<>();
        List<ZLinkStoreMutation> opaqueMutations = new ArrayList<>();
        Set<ZLinkStoreKey> comparedKeys = new LinkedHashSet<>();
        List<Outcome> outcomes = new ArrayList<>(entries.size());
        int acceptedCount = 0;
        boolean[] readOverlay = {false};
        Function<ZLinkStoreKey, byte[]> counter =
                key -> {
                    if (counterOverlay.containsKey(key)) {
                        readOverlay[0] = true;
                        return counterOverlay.get(key);
                    }
                    if (!decision.live(key)) return null;
                    byte[] bytes = values.get(key);
                    if (bytes == null)
                        throw new ArithmeticException("Invalid Location Store counter");
                    return bytes;
                };
        for (var entry : entries) {
            var request = entry.request;
            RuntimeException corruptKey =
                    entryError(
                            request,
                            perEntryKeys.getOrDefault(entry, Set.of()),
                            decision,
                            payloadErrors);
            if (corruptKey != null) {
                outcomes.add(new Outcome(entry, null, corruptKey));
                continue;
            }
            readOverlay[0] = false;
            try {
                boolean allMatch = true;
                for (var condition : request.conditions()) {
                    boolean matches =
                            switch (condition) {
                                case ZLinkStoreMissingCondition missing ->
                                        !decision.live(missing.key());
                                case ZLinkStoreVersionCondition version ->
                                        decision.live(version.key())
                                                && Objects.equals(
                                                        EtcdEncoding.decodeVersion(
                                                                version.expected().value()),
                                                        new EtcdEncoding.Version(
                                                                decision.cluster(),
                                                                decision.observations()
                                                                        .get(version.key())
                                                                        .metadata()
                                                                        .getModRevision()));
                                case ZLinkStoreValueCondition value ->
                                        Arrays.equals(values.get(value.key()), value.expected());
                                case ZLinkStoreSumAtMostCondition sum -> sum.matches(counter);
                            };
                    if (!matches) {
                        allMatch = false;
                        break;
                    }
                }
                if (!allMatch) {
                    if (readOverlay[0]) addDecisionKeys(comparedKeys, request);
                    outcomes.add(new Outcome(entry, new ZLinkStoreWriteConflict(now), null));
                    continue;
                }
                List<ZLinkStoreMutation> entryOpaque = new ArrayList<>();
                Map<ZLinkStoreKey, byte[]> entryCounters = new LinkedHashMap<>();
                for (var mutation : request.mutations()) {
                    if (mutation instanceof ZLinkStoreAdd add) {
                        ZLinkStorePut resolved = add.resolve(counter.apply(add.key()));
                        entryCounters.put(add.key(), resolved.bytes());
                    } else if (mutation instanceof ZLinkStorePut put) {
                        long expires =
                                put.retention() == null
                                        ? 0
                                        : decision.now() + EtcdEncoding.retention(put.retention());
                        if (expires > EtcdEncoding.MAX_TIME)
                            throw new IllegalArgumentException("Store expiry exceeds its bound.");
                        entryOpaque.add(put);
                    } else {
                        entryOpaque.add(mutation);
                    }
                }
                counterOverlay.putAll(entryCounters);
                opaqueMutations.addAll(entryOpaque);
                addDecisionKeys(comparedKeys, request);
                outcomes.add(new Outcome(entry, null, null));
                acceptedCount++;
            } catch (ArithmeticException corrupt) {
                if (readOverlay[0]) addDecisionKeys(comparedKeys, request);
                outcomes.add(new Outcome(entry, new ZLinkStoreWriteCorrupt(now), null));
            } catch (IllegalArgumentException invalid) {
                outcomes.add(new Outcome(entry, null, invalid));
            }
        }
        long minimumExpiry = Long.MAX_VALUE;
        for (var key : comparedKeys) {
            var info = decision.observations().get(key).info();
            if (info != null && info.hasExpiry() && !info.expired(decision.now()))
                minimumExpiry = Math.min(minimumExpiry, info.expiresAt());
        }
        return new Evaluation(
                outcomes,
                acceptedCount,
                minimumExpiry,
                comparedKeys,
                opaqueMutations,
                counterOverlay);
    }

    private TxnRequest applyRequest(
            List<ZLinkStoreMutation> opaqueMutations,
            Map<ZLinkStoreKey, byte[]> counterOverlay,
            Set<ZLinkStoreKey> comparedKeys,
            Decision decision,
            long minimumExpiry,
            ReadPlan retryPlan) {
        TxnRequest.Builder apply = TxnRequest.newBuilder().addCompare(exists(clock, true));
        if (minimumExpiry != Long.MAX_VALUE)
            apply.addCompare(
                    Compare.newBuilder()
                            .setKey(clock)
                            .setTarget(Compare.CompareTarget.VALUE)
                            .setResult(Compare.CompareResult.LESS)
                            .setValue(EtcdEncoding.clock(minimumExpiry)));
        for (var key : comparedKeys) {
            ByteString encoded = metadataKey(keyBytes(key));
            KeyValue metadata = decision.observations().get(key).metadata();
            apply.addCompare(
                    metadata == null
                            ? exists(encoded, false)
                            : Compare.newBuilder()
                                    .setKey(encoded)
                                    .setTarget(Compare.CompareTarget.MOD)
                                    .setResult(Compare.CompareResult.EQUAL)
                                    .setModRevision(metadata.getModRevision())
                                    .build());
        }
        for (var mutation : opaqueMutations) {
            ByteString key = keyBytes(mutation.key());
            if (mutation instanceof ZLinkStorePut put) {
                byte[] bytes = put.bytes();
                long expires =
                        put.retention() == null
                                ? 0
                                : decision.now() + EtcdEncoding.retention(put.retention());
                apply.addSuccess(
                        RequestOp.newBuilder()
                                .setRequestPut(
                                        PutRequest.newBuilder()
                                                .setKey(metadataKey(key))
                                                .setValue(
                                                        EtcdEncoding.metadata(
                                                                put.retention() != null,
                                                                expires,
                                                                bytes.length))));
                apply.addSuccess(
                        RequestOp.newBuilder()
                                .setRequestPut(
                                        PutRequest.newBuilder()
                                                .setKey(payloadKey(key))
                                                .setValue(ByteString.copyFrom(bytes))));
            } else {
                apply.addSuccess(
                        RequestOp.newBuilder()
                                .setRequestDeleteRange(
                                        DeleteRangeRequest.newBuilder().setKey(metadataKey(key))));
                apply.addSuccess(
                        RequestOp.newBuilder()
                                .setRequestDeleteRange(
                                        DeleteRangeRequest.newBuilder().setKey(payloadKey(key))));
            }
        }
        for (var counter : counterOverlay.entrySet()) {
            ByteString key = keyBytes(counter.getKey());
            byte[] bytes = counter.getValue();
            apply.addSuccess(
                    RequestOp.newBuilder()
                            .setRequestPut(
                                    PutRequest.newBuilder()
                                            .setKey(metadataKey(key))
                                            .setValue(
                                                    EtcdEncoding.metadata(
                                                            false, 0, bytes.length))));
            apply.addSuccess(
                    RequestOp.newBuilder()
                            .setRequestPut(
                                    PutRequest.newBuilder()
                                            .setKey(payloadKey(key))
                                            .setValue(ByteString.copyFrom(bytes))));
        }
        appendDecisionReads(apply, retryPlan, true);
        return apply.build();
    }

    private static ZLinkStoreWriteResult applied(
            List<ZLinkStoreMutation> mutations, Instant now, long cluster, long revision) {
        Map<ZLinkStoreKey, ZLinkStoreVersion> versions = new LinkedHashMap<>();
        ZLinkStoreVersion version = new ZLinkStoreVersion(EtcdEncoding.version(cluster, revision));
        for (var mutation : mutations)
            if (mutation instanceof ZLinkStorePut || mutation instanceof ZLinkStoreAdd)
                versions.put(mutation.key(), version);
        return new ZLinkStoreWriteApplied(versions, now);
    }

    @Override
    public CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        return run(
                cancellation,
                operation -> {
                    if (request == null || request.limit() < 1 || request.limit() > 1000)
                        throw new IllegalArgumentException("Invalid Store page limit.");
                    ByteString prefix = EtcdEncoding.validateKey(request.prefix(), true);
                    EtcdCursor.Snapshot snapshot = null;
                    if (request.cursor() != null) {
                        systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits
                                .validateCursor(request.cursor().value());
                        snapshot = cursors.decode(request.cursor().value(), namespace, prefix);
                        if (snapshot == null)
                            return CompletableFuture.completedFuture(new ZLinkStoreScanExpired());
                    }
                    var previous = snapshot;
                    long started = System.nanoTime();
                    return client.txn(
                                    TxnRequest.newBuilder().addSuccess(readKey(clock, 0)).build(),
                                    operation)
                            .thenCompose(
                                    observed -> {
                                        long now = storeNow(observed);
                                        if (previous != null
                                                && previous.cluster()
                                                        != observed.getHeader().getClusterId())
                                            return CompletableFuture.completedFuture(
                                                    new ZLinkStoreScanExpired());
                                        var current =
                                                previous == null
                                                        ? new EtcdCursor.Snapshot(
                                                                observed.getHeader().getClusterId(),
                                                                observed.getHeader().getRevision(),
                                                                now,
                                                                started,
                                                                ByteString.EMPTY)
                                                        : previous;
                                        return scanMetadata(
                                                request,
                                                prefix,
                                                current,
                                                operation,
                                                new ArrayList<>(),
                                                0);
                                    })
                            .exceptionallyCompose(
                                    error -> {
                                        if (EtcdClient.unwrap(error)
                                                        instanceof EtcdClient.CallFailure failure
                                                && failure.kind == EtcdClient.ErrorKind.COMPACTION)
                                            return CompletableFuture.completedFuture(
                                                    new ZLinkStoreScanExpired());
                                        return CompletableFuture.failedFuture(
                                                EtcdClient.unwrap(error));
                                    });
                });
    }

    private record Selected(ByteString key, KeyValue metadata, EtcdEncoding.Metadata info) {}

    private CompletableFuture<ZLinkStoreScanResult> scanMetadata(
            ZLinkStoreScanRequest request,
            ByteString prefix,
            EtcdCursor.Snapshot snapshot,
            EtcdClient.Operation operation,
            List<Selected> selected,
            int size) {
        if (snapshot.expired())
            return CompletableFuture.completedFuture(new ZLinkStoreScanExpired());
        ByteString start =
                snapshot.last().isEmpty()
                        ? metadataKey(prefix)
                        : metadataKey(snapshot.last()).concat(ByteString.copyFrom(new byte[] {0}));
        RangeRequest rangeRequest =
                RangeRequest.newBuilder()
                        .setKey(start)
                        .setRangeEnd(EtcdEncoding.prefixEnd(metadataKey(prefix)))
                        .setRevision(snapshot.revision())
                        .setLimit(1000)
                        .setSortOrder(RangeRequest.SortOrder.ASCEND)
                        .setSortTarget(RangeRequest.SortTarget.KEY)
                        .build();
        return client.range(rangeRequest, operation)
                .thenCompose(
                        range ->
                                selectScanPage(
                                        request, prefix, snapshot, operation, selected, size,
                                        range));
    }

    private CompletableFuture<ZLinkStoreScanResult> selectScanPage(
            ZLinkStoreScanRequest request,
            ByteString prefix,
            EtcdCursor.Snapshot snapshot,
            EtcdClient.Operation operation,
            List<Selected> selected,
            int size,
            RangeResponse range) {
        if (range.getHeader().getClusterId() != snapshot.cluster())
            return CompletableFuture.completedFuture(new ZLinkStoreScanExpired());
        ByteString last = snapshot.last();
        int pageSize = size;
        boolean more = false;
        for (KeyValue metadata : range.getKvsList()) {
            ByteString key = metadata.getKey().substring(metadataKey(ByteString.EMPTY).size());
            EtcdEncoding.storedKey(key);
            var info = EtcdEncoding.decodeMetadata(metadata.getValue());
            if (info.expired(snapshot.now())) {
                last = key;
                continue;
            }
            int itemSize =
                    key.size()
                            + info.payloadLength()
                            + EtcdEncoding.version(snapshot.cluster(), metadata.getModRevision())
                                    .length()
                            + 128;
            if (selected.size() == request.limit()
                    || pageSize + itemSize > EtcdEncoding.MAX_PAGE_BYTES) {
                more = true;
                break;
            }
            pageSize += itemSize;
            selected.add(new Selected(key, metadata, info));
            last = key;
        }
        var advanced = snapshot.advance(last);
        if (!more && range.getMore()) {
            if (range.getKvsCount() == 0) throw EtcdEncoding.failure();
            return scanMetadata(request, prefix, advanced, operation, selected, pageSize);
        }
        return readScanPayloads(prefix, advanced, operation, selected, more);
    }

    private CompletableFuture<ZLinkStoreScanResult> readScanPayloads(
            ByteString prefix,
            EtcdCursor.Snapshot snapshot,
            EtcdClient.Operation operation,
            List<Selected> selected,
            boolean hasMore) {
        TxnRequest.Builder payloadRequest = TxnRequest.newBuilder();
        for (var item : selected)
            payloadRequest.addSuccess(readKey(payloadKey(item.key()), snapshot.revision()));
        CompletableFuture<TxnResponse> payloads =
                selected.isEmpty()
                        ? CompletableFuture.completedFuture(null)
                        : client.txn(payloadRequest.build(), operation);
        return payloads.thenApply(
                response -> scanPage(prefix, snapshot, selected, hasMore, response));
    }

    private ZLinkStoreScanResult scanPage(
            ByteString prefix,
            EtcdCursor.Snapshot snapshot,
            List<Selected> selected,
            boolean hasMore,
            TxnResponse response) {
        if (snapshot.expired()
                || (response != null && response.getHeader().getClusterId() != snapshot.cluster()))
            return new ZLinkStoreScanExpired();
        List<ZLinkStoreScanItem> items = new ArrayList<>();
        for (int i = 0; i < selected.size(); i++) {
            var item = selected.get(i);
            var payload = one(response.getResponses(i).getResponseRange());
            record(item.metadata(), payload);
            items.add(
                    new ZLinkStoreScanItem(
                            new ZLinkStoreKey(EtcdEncoding.storedKey(item.key())),
                            value(
                                    item.metadata(),
                                    payload,
                                    item.info(),
                                    snapshot.cluster(),
                                    snapshot.now())));
        }
        return new ZLinkStoreScanPageResult(
                new ZLinkStoreScanPage(
                        items,
                        hasMore
                                ? new ZLinkStoreScanCursor(
                                        cursors.encode(snapshot, namespace, prefix))
                                : null,
                        Instant.ofEpochMilli(snapshot.now())));
    }

    @Override
    public void close() {
        boolean owner;
        boolean interrupted = false;
        synchronized (lifetime) {
            owner = !closing;
            closing = true;
        }
        if (owner) {
            List<EtcdSharedWrites.Entry.Delivery> drainedDeliveries = sharedWrites.close();
            synchronized (lifetime) {
                while (active != 0)
                    try {
                        lifetime.wait();
                    } catch (InterruptedException error) {
                        interrupted = true;
                    }
            }
            try {
                closeClient();
                scheduler.shutdownNow();
                while (!scheduler.isTerminated()) {
                    try {
                        scheduler.awaitTermination(1, TimeUnit.SECONDS);
                    } catch (InterruptedException error) {
                        interrupted = true;
                    }
                }
                closed.complete(null);
            } catch (RuntimeException error) {
                closed.completeExceptionally(error);
                throw error;
            } finally {
                EtcdSharedWrites.deliver(drainedDeliveries);
                if (interrupted) Thread.currentThread().interrupt();
            }
        } else closed.join();
    }
}
