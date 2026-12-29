package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.transport.ZLinkEndpointNotation;
import systems.zlink.framework.runtime.locations.ZLinkLiveLocationRows;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

final class ZLinkClientServerLocationRuntime implements AutoCloseable {
    private final ZLinkLocationRepository store;
    private final ZLinkLiveLocationRows liveRows;
    private final Supplier<ZLinkLocationOwnerToken> owner;
    private final ZLinkChannelSocketRegistry sockets;
    private final Duration pollingInterval;
    private final Duration ownerLeaseTtl;
    private final LongSupplier nanoTime;
    private final int pageSize;
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final Map<String, PublishedServer> published = new LinkedHashMap<>();
    private final ScheduledExecutorService scheduler;
    private final Executor infrastructureExecutor;
    private ScheduledFuture<?> scheduledTick;
    volatile boolean running;
    private boolean draining;
    private long lifecycleEpoch;
    private CompletableFuture<Void> admittedTick;
    private CompletableFuture<Void> stopCompletion;
    private final Map<String, List<ZLinkClientServerServerDescriptor>> lastLiveDescriptors =
            new LinkedHashMap<>();
    private final Set<String> storeReadFailedChannels = new HashSet<>();
    private final Map<String, Long> storeRecoveredAtNanos = new LinkedHashMap<>();

    ZLinkClientServerLocationRuntime(
            ZLinkLocationRepository store,
            ZLinkLiveLocationRows liveRows,
            Supplier<ZLinkLocationOwnerToken> owner,
            ZLinkChannelSocketRegistry sockets,
            ScheduledExecutorService scheduler,
            Executor infrastructureExecutor,
            Duration pollingInterval,
            Duration ownerLeaseTtl,
            LongSupplier nanoTime,
            int pageSize) {
        this.store = Objects.requireNonNull(store, "store");
        this.liveRows = Objects.requireNonNull(liveRows, "liveRows");
        this.owner = Objects.requireNonNull(owner, "owner");
        this.sockets = Objects.requireNonNull(sockets, "sockets");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.infrastructureExecutor =
                Objects.requireNonNull(infrastructureExecutor, "infrastructureExecutor");
        this.pollingInterval = Objects.requireNonNull(pollingInterval, "pollingInterval");
        this.ownerLeaseTtl = Objects.requireNonNull(ownerLeaseTtl, "ownerLeaseTtl");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.pageSize = pageSize;
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    CompletionStage<Void> start(List<ZLinkChannelRuntime.AutoConnectSurface> surfaces) {
        StartState start =
                inStateLane(
                        () -> {
                            if (running) {
                                return StartState.alreadyRunning();
                            }
                            if (stopCompletion != null && !stopCompletion.isDone()) {
                                return StartState.stoppingState();
                            }
                            lifecycleEpoch = Math.addExact(lifecycleEpoch, 1);
                            running = true;
                            draining = false;
                            stopCompletion = null;
                            lastLiveDescriptors.clear();
                            storeReadFailedChannels.clear();
                            storeRecoveredAtNanos.clear();
                            return StartState.started(lifecycleEpoch);
                        });
        if (start.stopping()) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("ClientServer location runtime is stopping"));
        }
        if (!start.started()) {
            return CompletableFuture.completedFuture(null);
        }
        initializePublishedServers(surfaces);
        return admitTick(surfaces, start.epoch(), false);
    }

    CompletionStage<Void> markDraining() {
        List<ZLinkClientServerServerDescriptor> updates = new ArrayList<>();
        ZLinkLocationOwnerToken ownerToken = owner.get();
        CompletableFuture<Void> pendingTick =
                inStateLane(
                        () -> {
                            draining = true;
                            for (Map.Entry<String, PublishedServer> entry : published.entrySet()) {
                                PublishedServer current = entry.getValue();
                                long nextRevision = current.revision() + 1;
                                ZLinkClientServerServerDescriptor descriptor =
                                        descriptor(
                                                ownerToken,
                                                entry.getKey(),
                                                current,
                                                nextRevision,
                                                current.weight(),
                                                ZLinkFrameworkRuntimeState.DRAINING);
                                entry.setValue(
                                        current.withRevisionAndDescriptor(
                                                nextRevision, descriptor));
                                updates.add(descriptor);
                            }
                            return admittedTick;
                        });
        for (ZLinkClientServerServerDescriptor descriptor : updates) {
            sockets.setClientServerServerDescriptor(descriptor.channelName(), descriptor);
        }
        CompletionStage<Void> settled =
                pendingTick == null
                        ? CompletableFuture.completedFuture(null)
                        : pendingTick.handle((ignored, failure) -> null);
        return settled.thenCompose(
                ignored -> {
                    List<CompletionStage<?>> writes = new ArrayList<>(updates.size());
                    for (ZLinkClientServerServerDescriptor descriptor : updates) {
                        writes.add(
                                store.updateClientServer(
                                        descriptor, ZLinkLocationWriteIntent.RENEW));
                    }
                    return all(writes);
                });
    }

    CompletionStage<Void> stop() {
        StopState stop =
                inStateLane(
                        () -> {
                            if (!running) {
                                return StopState.alreadyStopped(stopCompletion);
                            }
                            ScheduledFuture<?> task = scheduledTick;
                            scheduledTick = null;
                            running = false;
                            lifecycleEpoch = Math.addExact(lifecycleEpoch, 1);
                            Map<String, PublishedServer> servers = Map.copyOf(published);
                            CompletableFuture<Void> pendingTick = admittedTick;
                            CompletableFuture<Void> completion = new CompletableFuture<>();
                            stopCompletion = completion;
                            return StopState.stopping(servers, pendingTick, completion, task);
                        });
        if (!stop.stopping()) {
            return stop.completion() == null
                    ? CompletableFuture.completedFuture(null)
                    : stop.completion();
        }
        if (stop.task() != null) stop.task().cancel(false);
        CompletionStage<Void> settled =
                stop.pendingTick() == null
                        ? CompletableFuture.completedFuture(null)
                        : stop.pendingTick().handle((ignored, failure) -> null);
        settled.thenCompose(ignored -> removePublishedServers(stop.servers()))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                stop.completion()
                                        .completeAsync(
                                                () -> null,
                                                ZLinkExecutionSubmission.infrastructureExecutor());
                            } else {
                                stop.completion()
                                        .completeAsync(
                                                () -> {
                                                    throw new CompletionException(failure);
                                                },
                                                ZLinkExecutionSubmission.infrastructureExecutor());
                            }
                        });
        return stop.completion();
    }

    private CompletionStage<Void> removePublishedServers(Map<String, PublishedServer> servers) {
        if (servers.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        ZLinkLocationOwnerToken ownerToken = owner.get();
        List<CompletionStage<?>> removals = new ArrayList<>();
        for (Map.Entry<String, PublishedServer> entry : servers.entrySet()) {
            PublishedServer server = entry.getValue();
            sockets.setClientServerServerDescriptor(entry.getKey(), null);
            removals.add(
                    store.removeClientServer(
                            new ZLinkClientServerServerDescriptorKey(
                                    entry.getKey(), server.serverRid()),
                            ownerToken));
        }
        return all(removals);
    }

    private void initializePublishedServers(List<ZLinkChannelRuntime.AutoConnectSurface> surfaces) {
        for (ZLinkChannelRuntime.AutoConnectSurface surface : surfaces) {
            if (surface.type() != ZLinkAutoConnectType.CLIENT_SERVER
                    || surface.role() != ZLinkLocationRole.ROUTER) {
                continue;
            }
            if (inStateLane(() -> published.containsKey(surface.meshName()))) {
                continue;
            }
            ZLinkClientServerServerDescriptor local =
                    sockets.clientServerServerDescriptor(surface.meshName());
            PublishedServer server =
                    new PublishedServer(
                            local == null ? surface.nodeRid() : local.serverRid(),
                            local == null ? positiveRandomLong() : local.lifecycleGeneration(),
                            local == null ? 1 : local.descriptorRevision(),
                            local == null ? surface.endpoint() : local.endpoint(),
                            local == null ? surface.weight() : local.weight(),
                            null,
                            false);
            ZLinkClientServerServerDescriptor descriptor =
                    descriptor(
                            owner.get(),
                            surface.meshName(),
                            server,
                            server.revision(),
                            server.weight(),
                            ZLinkFrameworkRuntimeState.SERVING);
            boolean publishedNow =
                    inStateLane(
                            () -> {
                                if (published.containsKey(surface.meshName())) {
                                    return false;
                                }
                                published.put(
                                        surface.meshName(), server.withDescriptor(descriptor));
                                return true;
                            });
            if (!publishedNow) continue;
            sockets.setClientServerServerDescriptor(surface.meshName(), descriptor);
        }
    }

    CompletionStage<Void> tick(List<ZLinkChannelRuntime.AutoConnectSurface> surfaces, long epoch) {
        List<CompletionStage<?>> work = new ArrayList<>();
        List<PublishedUpdate> publishes = new ArrayList<>();
        ZLinkLocationOwnerToken ownerToken = owner.get();
        boolean active =
                inStateLane(
                        () -> {
                            if (!running || lifecycleEpoch != epoch) {
                                return false;
                            }
                            if (!draining) {
                                for (Map.Entry<String, PublishedServer> entry :
                                        published.entrySet()) {
                                    PublishedServer current = entry.getValue();
                                    publishes.add(new PublishedUpdate(entry.getKey(), current));
                                }
                            }
                            return true;
                        });
        if (!active) return CompletableFuture.completedFuture(null);
        for (PublishedUpdate publishing : publishes) {
            String channelName = publishing.channelName();
            PublishedServer server = publishing.server();
            int weight = sockets.clientServerServerWeight(channelName, server.weight());
            if (weight != server.weight()) {
                server =
                        inStateLane(
                                () -> {
                                    PublishedServer current = published.get(channelName);
                                    if (current == null || current != publishing.server()) {
                                        return null;
                                    }
                                    ZLinkFrameworkRuntimeState state =
                                            current.descriptor() == null
                                                    ? ZLinkFrameworkRuntimeState.SERVING
                                                    : current.descriptor().state();
                                    PublishedServer changed =
                                            current.withWeight(weight, current.revision() + 1);
                                    ZLinkClientServerServerDescriptor descriptor =
                                            descriptor(
                                                    ownerToken,
                                                    channelName,
                                                    changed,
                                                    changed.revision(),
                                                    weight,
                                                    state);
                                    changed = changed.withDescriptor(descriptor);
                                    published.put(channelName, changed);
                                    return changed;
                                });
                if (server == null) continue;
            }
            PublishedServer toPublish = server;
            sockets.setClientServerServerDescriptor(channelName, toPublish.descriptor());
            work.add(
                    store.updateClientServer(
                                    toPublish.descriptor(),
                                    toPublish.claimed()
                                            ? ZLinkLocationWriteIntent.RENEW
                                            : ZLinkLocationWriteIntent.NEW_CLAIM)
                            .thenAccept(
                                    result -> {
                                        if (result.status() != ZLinkLocationWriteStatus.STORED) {
                                            throw new IllegalStateException(
                                                    "ClientServer descriptor publication was"
                                                            + " fenced: "
                                                            + channelName
                                                            + "/"
                                                            + result.status());
                                        }
                                        inStateLane(
                                                () -> {
                                                    PublishedServer owned =
                                                            published.get(channelName);
                                                    if (running
                                                            && lifecycleEpoch == epoch
                                                            && owned != null
                                                            && owned.lifecycleGeneration()
                                                                    == toPublish
                                                                            .lifecycleGeneration()
                                                            && owned.revision()
                                                                    == toPublish.revision()) {
                                                        published.put(
                                                                channelName, owned.withClaimed());
                                                    }
                                                    return null;
                                                });
                                    }));
        }
        Set<String> clientChannels = clientChannels(surfaces);
        for (String channelName : clientChannels) {
            long scanStartedAt = nanoTime.getAsLong();
            work.add(
                    listAll(channelName)
                            .handle(
                                    (descriptors, failure) -> {
                                        if (failure != null) {
                                            markStoreReadFailed(channelName);
                                            return null;
                                        }
                                        return descriptors;
                                    })
                            .thenCompose(
                                    descriptors -> {
                                        if (descriptors == null) {
                                            return CompletableFuture.completedFuture(null);
                                        }
                                        var candidates =
                                                descriptors.stream()
                                                        .filter(
                                                                descriptor ->
                                                                        descriptor
                                                                                        .channelName()
                                                                                        .equals(
                                                                                                channelName)
                                                                                && descriptor
                                                                                                .state()
                                                                                        != ZLinkFrameworkRuntimeState
                                                                                                .STOPPED
                                                                                && descriptor
                                                                                                .state()
                                                                                        != ZLinkFrameworkRuntimeState
                                                                                                .ERROR)
                                                        .toList();
                                        return liveRows.clientServers(candidates)
                                                .thenAccept(
                                                        live -> {
                                                            inStateLane(
                                                                    () -> {
                                                                        if (storeReadFailedChannels
                                                                                .remove(
                                                                                        channelName)) {
                                                                            storeRecoveredAtNanos
                                                                                    .put(
                                                                                            channelName,
                                                                                            nanoTime
                                                                                                    .getAsLong());
                                                                        }
                                                                        return null;
                                                                    });
                                                            reconcile(
                                                                    channelName,
                                                                    live,
                                                                    epoch,
                                                                    scanStartedAt);
                                                        });
                                    }));
        }
        return all(work);
    }

    private CompletionStage<List<ZLinkClientServerServerDescriptor>> listAll(String channelName) {
        List<ZLinkClientServerServerDescriptor> result = new ArrayList<>();
        return listPage(channelName, null, result).thenApply(ignored -> result);
    }

    private CompletionStage<Void> listPage(
            String channelName, String cursor, List<ZLinkClientServerServerDescriptor> result) {
        return store.listClientServers(channelName, new ZLinkPageRequest(pageSize, cursor))
                .thenCompose(
                        page -> {
                            result.addAll(page.items());
                            return page.continuationToken() == null
                                            || page.continuationToken().isBlank()
                                    ? CompletableFuture.completedFuture(null)
                                    : listPage(channelName, page.continuationToken(), result);
                        });
    }

    private void reconcile(
            String channelName,
            List<ZLinkClientServerServerDescriptor> liveDescriptors,
            long epoch,
            long scanStartedAt) {
        boolean active = inStateLane(() -> running && lifecycleEpoch == epoch);
        if (!active) {
            return;
        }
        List<ZLinkClientServerServerDescriptor> previous =
                inStateLane(() -> lastLiveDescriptors.getOrDefault(channelName, List.of()));
        boolean deferRemoval =
                inStateLane(
                        () -> {
                            boolean defer =
                                    deferMissingDescriptors(
                                            scanStartedAt,
                                            storeRecoveredAtNanos.get(channelName),
                                            ownerLeaseTtl);
                            if (!defer) storeRecoveredAtNanos.remove(channelName);
                            return defer;
                        });
        List<ZLinkClientServerServerDescriptor> snapshot =
                descriptorsForScan(liveDescriptors, previous, deferRemoval);
        inStateLane(
                () -> {
                    lastLiveDescriptors.put(channelName, snapshot);
                    return null;
                });
        sockets.replaceClientServerAutomaticDescriptors(channelName, snapshot);
    }

    static boolean deferMissingDescriptors(
            long scanStartedAt, Long recoveredAt, Duration ownerLeaseTtl) {
        return recoveredAt != null && scanStartedAt - recoveredAt < ownerLeaseTtl.toNanos();
    }

    private void markStoreReadFailed(String channelName) {
        inStateLane(
                () -> {
                    storeReadFailedChannels.add(channelName);
                    storeRecoveredAtNanos.remove(channelName);
                    return null;
                });
    }

    static List<ZLinkClientServerServerDescriptor> descriptorsForScan(
            List<ZLinkClientServerServerDescriptor> live,
            List<ZLinkClientServerServerDescriptor> previous,
            boolean deferRemoval) {
        if (!deferRemoval) return List.copyOf(live);
        List<ZLinkClientServerServerDescriptor> result = new ArrayList<>(live);
        Set<String> present = new HashSet<>();
        for (ZLinkClientServerServerDescriptor descriptor : live) {
            present.add(ZLinkEndpointNotation.normalize(descriptor.endpoint()));
        }
        for (ZLinkClientServerServerDescriptor descriptor : previous) {
            if (!present.contains(ZLinkEndpointNotation.normalize(descriptor.endpoint()))) {
                result.add(descriptor);
            }
        }
        return List.copyOf(result);
    }

    private static ZLinkClientServerServerDescriptor descriptor(
            ZLinkLocationOwnerToken ownerToken,
            String channelName,
            PublishedServer server,
            long revision,
            int weight,
            ZLinkFrameworkRuntimeState state) {
        return new ZLinkClientServerServerDescriptor(
                channelName,
                server.serverRid(),
                server.lifecycleGeneration(),
                revision,
                server.endpoint(),
                weight,
                state,
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                ownerToken.ownerId(),
                ownerToken.leaseGeneration(),
                Instant.EPOCH);
    }

    private void schedule(List<ZLinkChannelRuntime.AutoConnectSurface> surfaces, long epoch) {
        boolean active = inStateLane(() -> running && lifecycleEpoch == epoch);
        if (!active) return;
        ScheduledFuture<?> scheduled =
                scheduler.schedule(
                        () -> admitTick(surfaces, epoch, true),
                        pollingInterval.toMillis(),
                        TimeUnit.MILLISECONDS);
        boolean cancel =
                inStateLane(
                        () -> {
                            if (!running || lifecycleEpoch != epoch) return true;
                            scheduledTick = scheduled;
                            return false;
                        });
        if (cancel) scheduled.cancel(false);
    }

    CompletionStage<Void> admitTick(
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces,
            long epoch,
            boolean retryAfterFailure) {
        TickAdmission admission =
                inStateLane(
                        () -> {
                            if (!running || lifecycleEpoch != epoch) {
                                return null;
                            }
                            if (admittedTick != null) {
                                return new TickAdmission(admittedTick, false);
                            }
                            CompletableFuture<Void> next = new CompletableFuture<>();
                            admittedTick = next;
                            return new TickAdmission(next, true);
                        });
        if (admission == null) return CompletableFuture.completedFuture(null);
        if (!admission.admitted()) return admission.settlement();
        CompletableFuture<Void> settlement = admission.settlement();
        try {
            infrastructureExecutor.execute(
                    () -> runAdmittedTick(surfaces, epoch, retryAfterFailure, settlement));
        } catch (RejectedExecutionException closing) {
            settleTick(surfaces, epoch, retryAfterFailure, settlement, closing);
        }
        return settlement;
    }

    private void runAdmittedTick(
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces,
            long epoch,
            boolean retryAfterFailure,
            CompletableFuture<Void> settlement) {
        CompletionStage<Void> work;
        try {
            work = tick(surfaces, epoch);
        } catch (RuntimeException failure) {
            settleTick(surfaces, epoch, retryAfterFailure, settlement, failure);
            return;
        }
        work.whenComplete(
                (ignored, failure) ->
                        settleTick(surfaces, epoch, retryAfterFailure, settlement, failure));
    }

    private void settleTick(
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces,
            long epoch,
            boolean retryAfterFailure,
            CompletableFuture<Void> settlement,
            Throwable failure) {
        boolean scheduleNext =
                inStateLane(
                        () -> {
                            if (admittedTick == settlement) {
                                admittedTick = null;
                            }
                            return running
                                    && lifecycleEpoch == epoch
                                    && (failure == null || retryAfterFailure);
                        });
        Throwable terminalFailure = failure;
        if (scheduleNext) {
            try {
                schedule(surfaces, epoch);
            } catch (RuntimeException rejected) {
                terminalFailure = rejected;
            }
        }
        if (terminalFailure == null) {
            settlement.completeAsync(() -> null, ZLinkExecutionSubmission.infrastructureExecutor());
        } else {
            Throwable failureToComplete = terminalFailure;
            settlement.completeAsync(
                    () -> {
                        throw new CompletionException(failureToComplete);
                    },
                    ZLinkExecutionSubmission.infrastructureExecutor());
        }
    }

    private static Set<String> clientChannels(
            List<ZLinkChannelRuntime.AutoConnectSurface> surfaces) {
        Set<String> result = new HashSet<>();
        for (ZLinkChannelRuntime.AutoConnectSurface surface : surfaces) {
            // Spec 03-client-server-channel §3.1: automatic discovery runs alongside manual
            // endpoints so both sets reconcile into the single channel DEALER.
            if (surface.type() == ZLinkAutoConnectType.CLIENT_SERVER
                    && surface.role() == ZLinkLocationRole.DEALER) {
                result.add(surface.meshName());
            }
        }
        return result;
    }

    private static long positiveRandomLong() {
        return ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
    }

    private static CompletionStage<Void> all(List<CompletionStage<?>> stages) {
        return CompletableFuture.allOf(
                stages.stream()
                        .map(CompletionStage::toCompletableFuture)
                        .toArray(CompletableFuture[]::new));
    }

    @Override
    public void close() {
        stop();
    }

    private record PublishedServer(
            RoutingId serverRid,
            long lifecycleGeneration,
            long revision,
            String endpoint,
            int weight,
            ZLinkClientServerServerDescriptor descriptor,
            boolean claimed) {
        PublishedServer withDescriptor(ZLinkClientServerServerDescriptor value) {
            return new PublishedServer(
                    serverRid, lifecycleGeneration, revision, endpoint, weight, value, claimed);
        }

        PublishedServer withRevisionAndDescriptor(
                long nextRevision, ZLinkClientServerServerDescriptor value) {
            return new PublishedServer(
                    serverRid, lifecycleGeneration, nextRevision, endpoint, weight, value, claimed);
        }

        PublishedServer withWeight(int value, long nextRevision) {
            return new PublishedServer(
                    serverRid,
                    lifecycleGeneration,
                    nextRevision,
                    endpoint,
                    value,
                    descriptor,
                    claimed);
        }

        PublishedServer withClaimed() {
            return new PublishedServer(
                    serverRid, lifecycleGeneration, revision, endpoint, weight, descriptor, true);
        }
    }

    private record PublishedUpdate(String channelName, PublishedServer server) {}

    private record TickAdmission(CompletableFuture<Void> settlement, boolean admitted) {}

    private record StartState(boolean started, boolean stopping, long epoch) {
        private static StartState alreadyRunning() {
            return new StartState(false, false, 0);
        }

        private static StartState stoppingState() {
            return new StartState(false, true, 0);
        }

        private static StartState started(long epoch) {
            return new StartState(true, false, epoch);
        }
    }

    private record StopState(
            boolean stopping,
            Map<String, PublishedServer> servers,
            CompletableFuture<Void> pendingTick,
            CompletableFuture<Void> completion,
            ScheduledFuture<?> task) {
        private static StopState alreadyStopped(CompletableFuture<Void> completion) {
            return new StopState(false, Map.of(), null, completion, null);
        }

        private static StopState stopping(
                Map<String, PublishedServer> servers,
                CompletableFuture<Void> pendingTick,
                CompletableFuture<Void> completion,
                ScheduledFuture<?> task) {
            return new StopState(true, servers, pendingTick, completion, task);
        }
    }
}
