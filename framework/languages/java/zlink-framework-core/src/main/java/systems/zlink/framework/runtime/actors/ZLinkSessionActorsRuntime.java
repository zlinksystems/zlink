package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestCalls;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkShutdownDrainSignal;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamActorControl;
import systems.zlink.framework.runtime.streams.ZLinkStreamBindingIndex;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkSessionActor;
import systems.zlink.framework.streams.ZLinkSessionActors;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.LongFunction;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class ZLinkSessionActorsRuntime implements ZLinkSessionActors {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkSessionActorsRuntime.class.getName());
    static final Duration RELAY_SUBMIT_TIMEOUT = Duration.ofSeconds(30);
    private final ZLinkSessionRelayHeaders relayHeaders = new ZLinkSessionRelayHeaders();
    private Function<
                    Supplier<CompletionStage<ZLinkSessionActor>>,
                    CompletionStage<ZLinkSessionActor>>
            authenticationBindGuard;
    private final ZLinkBackendStreamSocket stream;

    private static ZLinkSessionDisconnected disconnectIdentity(
            ZLinkInternalSpotNode spotNode, long generation) {
        return new ZLinkSessionDisconnected(
                spotNode.routingId(), spotNode.localNodeGeneration(), generation);
    }

    private final Map<String, ZLinkInternalSpotNode> actorSpotNodes;
    private final RoutingId sessionRid;
    private final ZLinkActorRuntime actors;
    SessionBinder sessionBinder;
    private final ZLinkMessageSerializer serializer;
    private final LocalActorDispatcher localActorDispatcher;
    private final boolean nativeSessionRelayAttached;
    private final ZLinkStreamCodec defaultCodec;
    private final ZLinkMessageFlowTracer flow;
    private final Consumer<Throwable> closeSession;
    final Duration sessionRelocationSealTimeout;
    // This runtime is one Session owner's C2 state boundary.  Keep the concurrent
    // binding views below for the synchronous ZLinkSessionActors query surface;
    // all cross-collection state transitions run through this lane.
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final ZLinkStreamBindingIndex bindingIndex;
    private final ZLinkStreamBindingIndex.SessionRoutes pushRoutes;
    private final List<ZLinkSessionActor> bound = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, StoredBindingRoute> bindingRoutes =
            new ConcurrentHashMap<>();
    // A zero-generation submission can claim the current route only until the next submit.
    private final ConcurrentHashMap<String, ActorSlot> pendingInstallations =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, BindingTransition> bindingTransitions =
            new ConcurrentHashMap<>();
    //  Command 42 `sealed` result records keyed by (relocation identity, ActorId)
    //  (Session-Actor binding §8.3). A binding keeps its open seal record and at
    //  most its last closed one; the next seal or the binding's removal deletes it.
    private static final int ROUTE_TERMINAL_CAPACITY = 65_536;
    final java.util.HashMap<SealRecordKey, SealTerminal> sealTerminals = new java.util.HashMap<>();
    private final java.util.LinkedHashMap<SessionRelocationKey, RouteTerminal> routeTerminals =
            new java.util.LinkedHashMap<>();
    private final java.util.HashMap<SessionRelocationKey, RouteFlight> routeFlights =
            new java.util.HashMap<>();
    // Binding generations are unique across every Session of this Session owner
    // node lifecycle (Session-Actor binding §4). The node owns the counter.
    private final LongSupplier bindingGenerations;
    private final LongSupplier nanoTime;
    final java.util.HashMap<String, IngressGate> ingressGates = new java.util.HashMap<>();
    private long nextFallbackIngressSequence = 1;
    int nextActorSlot = 1;
    private ZLinkRelayMetadataPolicy metadataPolicy = ZLinkRelayMetadataPolicy.EMPTY;
    private volatile ZLinkShutdownDrainSignal drainSignal;
    private boolean relocationStopped;
    private final java.util.Set<SealRecordKey> failedRelocations = new java.util.HashSet<>();

    public ZLinkSessionActorsRuntime drainSignal(ZLinkShutdownDrainSignal drainSignal) {
        this.drainSignal = drainSignal;
        return this;
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    private <T> CompletionStage<T> onStateLane(Supplier<T> work) {
        return stateLane.runAsync(work);
    }

    public ZLinkSessionActorsRuntime metadataPolicy(
            Set<String> sessionToActorKeys, Set<String> actorToSessionKeys) {
        metadataPolicy = new ZLinkRelayMetadataPolicy(sessionToActorKeys, actorToSessionKeys);
        return this;
    }

    @FunctionalInterface
    interface SessionBinder {
        CompletionStage<Long> bind(
                ZLinkActor actor,
                ZLinkBoundSessionRuntime session,
                RoutingId node,
                RoutingId sessionId,
                Runnable validate);
    }

    @FunctionalInterface
    public interface LocalActorDispatcher {
        /** A dispatcher that returns a stage takes ownership of the payload. */
        CompletionStage<Void> dispatch(
                ZLinkBackendActorRef actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                long bindingGeneration,
                long sourceSessionSequence,
                ZLinkStreamHeader header,
                Message payload,
                java.util.function.Consumer<LocalActorReply> submitReply);
    }

    public record LocalActorReply(Message payload, ZLinkStreamCodec codec) {
        public LocalActorReply {
            Objects.requireNonNull(payload, "payload");
            Objects.requireNonNull(codec, "codec");
        }
    }

    @FunctionalInterface
    interface IngressAdmission {
        CompletionStage<Void> submit(LongFunction<CompletionStage<Void>> operation);
    }

    public void guardAuthenticationBind(
            Function<
                            Supplier<CompletionStage<ZLinkSessionActor>>,
                            CompletionStage<ZLinkSessionActor>>
                    guard) {
        authenticationBindGuard = Objects.requireNonNull(guard, "guard");
    }

    public void observeReplyAcceptance(java.util.function.Consumer<ZLinkStreamHeader> observer) {
        relayHeaders.observeReplyAcceptance(observer);
    }

    public void enterRelayDispatch(ZLinkStreamHeader header) {
        relayHeaders.enter(header);
    }

    public void enterRelayDispatch(ZLinkSessionDispatchContext dispatch, ZLinkStreamHeader header) {
        relayHeaders.enter(dispatch, header);
    }

    public void exitRelayDispatch() {
        relayHeaders.exit();
    }

    public void exitRelayDispatch(ZLinkSessionDispatchContext dispatch) {
        relayHeaders.exit(dispatch);
    }

    public ZLinkSessionActorsRuntime(
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            Consumer<Throwable> closeSession) {
        this(
                null,
                stream,
                sessionRid,
                actors,
                serializer,
                null,
                true,
                ZLinkStreamCodec.JSON,
                null,
                closeSession);
    }

    public ZLinkSessionActorsRuntime(
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            Consumer<Throwable> closeSession) {
        this(
                null,
                stream,
                sessionRid,
                actors,
                serializer,
                localActorDispatcher,
                nativeSessionRelayAttached,
                defaultCodec,
                null,
                closeSession);
    }

    public ZLinkSessionActorsRuntime(
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            Consumer<Throwable> closeSession) {
        this(
                spotNode,
                stream,
                sessionRid,
                actors,
                serializer,
                localActorDispatcher,
                nativeSessionRelayAttached,
                defaultCodec,
                null,
                closeSession);
    }

    public ZLinkSessionActorsRuntime(
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            ZLinkMessageFlowTracer flow,
            Consumer<Throwable> closeSession) {
        this(
                spotNode,
                stream,
                sessionRid,
                actors,
                serializer,
                localActorDispatcher,
                nativeSessionRelayAttached,
                defaultCodec,
                flow,
                defaultSessionRelocationSealTimeout(),
                closeSession);
    }

    public ZLinkSessionActorsRuntime(
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            ZLinkMessageFlowTracer flow,
            Duration sessionRelocationSealTimeout,
            Consumer<Throwable> closeSession) {
        this(
                spotNode,
                stream,
                sessionRid,
                actors,
                serializer,
                localActorDispatcher,
                nativeSessionRelayAttached,
                defaultCodec,
                flow,
                sessionRelocationSealTimeout,
                new AtomicLong()::incrementAndGet,
                closeSession);
    }

    public ZLinkSessionActorsRuntime(
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            ZLinkMessageFlowTracer flow,
            Duration sessionRelocationSealTimeout,
            LongSupplier bindingGenerations,
            Consumer<Throwable> closeSession) {
        this(
                spotNode,
                stream,
                sessionRid,
                actors,
                serializer,
                localActorDispatcher,
                nativeSessionRelayAttached,
                defaultCodec,
                flow,
                sessionRelocationSealTimeout,
                bindingGenerations,
                System::nanoTime,
                spotNode == null || actors == null ? Map.of() : Map.of(actors.meshName(), spotNode),
                closeSession);
    }

    ZLinkSessionActorsRuntime(
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            ZLinkMessageFlowTracer flow,
            Duration sessionRelocationSealTimeout,
            LongSupplier bindingGenerations,
            LongSupplier nanoTime,
            Map<String, ZLinkInternalSpotNode> actorSpotNodes,
            Consumer<Throwable> closeSession) {
        this(
                spotNode,
                stream,
                sessionRid,
                actors,
                serializer,
                localActorDispatcher,
                nativeSessionRelayAttached,
                defaultCodec,
                flow,
                sessionRelocationSealTimeout,
                bindingGenerations,
                nanoTime,
                null,
                () -> true,
                actorSpotNodes,
                closeSession);
    }

    public ZLinkSessionActorsRuntime(
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            ZLinkMessageFlowTracer flow,
            Duration sessionRelocationSealTimeout,
            LongSupplier bindingGenerations,
            ZLinkStreamBindingIndex bindingIndex,
            BooleanSupplier pushAdmissionOpen,
            Map<String, ZLinkInternalSpotNode> actorSpotNodes,
            Consumer<Throwable> closeSession) {
        this(
                spotNode,
                stream,
                sessionRid,
                actors,
                serializer,
                localActorDispatcher,
                nativeSessionRelayAttached,
                defaultCodec,
                flow,
                sessionRelocationSealTimeout,
                bindingGenerations,
                System::nanoTime,
                bindingIndex,
                pushAdmissionOpen,
                actorSpotNodes,
                closeSession);
    }

    private ZLinkSessionActorsRuntime(
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            ZLinkMessageFlowTracer flow,
            Duration sessionRelocationSealTimeout,
            LongSupplier bindingGenerations,
            LongSupplier nanoTime,
            ZLinkStreamBindingIndex bindingIndex,
            BooleanSupplier pushAdmissionOpen,
            Map<String, ZLinkInternalSpotNode> actorSpotNodes,
            Consumer<Throwable> closeSession) {
        this.bindingIndex =
                bindingIndex == null ? new ZLinkStreamBindingIndex(stateLane) : bindingIndex;
        this.pushRoutes = this.bindingIndex.forSession(this, pushAdmissionOpen, stream, sessionRid);
        Map<String, ZLinkInternalSpotNode> configuredActorSpotNodes =
                Objects.requireNonNull(actorSpotNodes, "actorSpotNodes");
        this.actorSpotNodes =
                configuredActorSpotNodes.isEmpty() && actors != null && spotNode != null
                        ? Map.of(actors.meshName(), spotNode)
                        : configuredActorSpotNodes;
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.bindingGenerations = Objects.requireNonNull(bindingGenerations, "bindingGenerations");
        this.stream = stream;
        this.sessionRid = sessionRid;
        this.actors = actors;
        this.sessionBinder = actors == null ? null : actors::bindSession;
        this.serializer = serializer;
        this.localActorDispatcher = localActorDispatcher;
        this.nativeSessionRelayAttached = nativeSessionRelayAttached;
        this.defaultCodec = defaultCodec == null ? ZLinkStreamCodec.JSON : defaultCodec;
        this.flow = flow;
        this.closeSession = Objects.requireNonNull(closeSession, "closeSession");
        this.sessionRelocationSealTimeout =
                validateSessionRelocationSealTimeout(sessionRelocationSealTimeout);
    }

    private static Duration defaultSessionRelocationSealTimeout() {
        return new ZLinkLocationOptions().sessionRelocationSealTimeout();
    }

    private static Duration validateSessionRelocationSealTimeout(Duration value) {
        ZLinkLocationOptions options = new ZLinkLocationOptions();
        options.setSessionRelocationSealTimeout(value);
        return options.sessionRelocationSealTimeout();
    }

    @Override
    public List<ZLinkSessionActor> bound() {
        return List.copyOf(bound);
    }

    @Override
    public CompletionStage<ZLinkSessionActor> bind(ZLinkActor actor) {
        return bindAuthenticated(() -> bindManagedAsyncCore(actor, nanoTime.getAsLong()));
    }

    @Override
    public CompletionStage<ZLinkSessionActor> bind(ActorRef actor) {
        return bindAuthenticated(() -> bindActorRef(actor));
    }

    @Override
    public CompletionStage<ZLinkSessionActor> bindOrGet(ActorRef actor) {
        return bind(actor);
    }

    private CompletionStage<ZLinkSessionActor> bindAuthenticated(
            Supplier<CompletionStage<ZLinkSessionActor>> bind) {
        return authenticationBindGuard == null ? bind.get() : authenticationBindGuard.apply(bind);
    }

    private CompletionStage<ZLinkSessionActor> bindActorRef(ActorRef actor) {
        long started = nanoTime.getAsLong();
        ZLinkBackendActorRef ref =
                new ZLinkBackendActorRef(
                        actor.nodeRid(), actor.actorId(), actor.objectGeneration());
        return bindBackendRef(ref, actor, started);
    }

    @Override
    public Optional<ZLinkSessionActor> find(String actorId) {
        return bound.stream().filter(actor -> actor.actorId().equals(actorId)).findFirst();
    }

    public Optional<ZLinkSessionActor> findBySlot(int actorSlot) {
        return findBySlot(actorSlot, -1);
    }

    public Optional<ZLinkSessionActor> findBySlot(int actorSlot, int udpGeneration) {
        return bound.stream()
                .map(ZLinkBoundActor.class::cast)
                .filter(
                        actor ->
                                actor.actorSlot() == actorSlot
                                        && (udpGeneration < 0
                                                || actor.udpGeneration() == udpGeneration))
                .map(ZLinkSessionActor.class::cast)
                .findFirst();
    }

    public CompletionStage<Void> notifyDisconnectedAll() {
        return notifyDisconnectedAll(RELAY_SUBMIT_TIMEOUT);
    }

    public CompletionStage<Void> notifyDisconnectedAll(Duration timeout) {
        return notifyDisconnectedAllCore(timeout, null, null);
    }

    public CompletionStage<Void> notifyDisconnectedAll(
            CompletionStage<Void> acceptedPackets,
            Duration timeout,
            CompletableFuture<Void> forcedStop) {
        if (bound.isEmpty()
                || acceptedPackets.toCompletableFuture().isDone()
                || forcedStop.isDone()) {
            return notifyDisconnectedAllCore(timeout, null, forcedStop);
        }
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        var deadline =
                ZLinkExecutionSubmission.orTimeout(
                        new CompletableFuture<Void>(), timeout.toNanos(), TimeUnit.NANOSECONDS);
        return CompletableFuture.anyOf(acceptedPackets.toCompletableFuture(), deadline, forcedStop)
                .handle((ignored, failure) -> null)
                .thenComposeAsync(
                        ignored ->
                                notifyDisconnectedAllCore(
                                        Duration.ofNanos(
                                                Math.max(0, deadlineNanos - System.nanoTime())),
                                        deadline,
                                        forcedStop),
                        ZLinkExecutionSubmission.infrastructureExecutor())
                .whenComplete((ignored, failure) -> deadline.complete(null));
    }

    private CompletionStage<Void> notifyDisconnectedAllCore(
            Duration timeout,
            CompletableFuture<Void> deadline,
            CompletableFuture<Void> forcedStop) {
        Objects.requireNonNull(timeout, "timeout");
        // A failed route closes the transport while other accepted seals still own their ingress.
        var remaining =
                inStateLane(
                        () ->
                                CompletableFuture.allOf(
                                        failedRelocations.isEmpty()
                                                ? new CompletableFuture<?>[0]
                                                : sealTerminals.values().stream()
                                                        .map(terminal -> terminal.drained)
                                                        .toArray(CompletableFuture[]::new)));
        if (!remaining.isDone()) {
            if (forcedStop != null)
                remaining =
                        CompletableFuture.anyOf(remaining, forcedStop).thenApply(ignored -> null);
            return remaining.thenComposeAsync(
                    ignored -> finishDisconnect(timeout, deadline, forcedStop),
                    ZLinkExecutionSubmission.infrastructureExecutor());
        }
        return finishDisconnect(timeout, deadline, forcedStop);
    }

    private CompletionStage<Void> finishDisconnect(
            Duration timeout,
            CompletableFuture<Void> deadline,
            CompletableFuture<Void> forcedStop) {
        StopRelocationState stopped = stopRelocationOwnerCore();
        List<ZLinkSessionActor> current =
                stopped == null ? List.copyOf(bound) : stopped.disconnected();
        completeRelocationStop(
                stopped,
                new ZLinkConfigurationException(
                        "Session disconnected while relocation state was pending"));
        CompletionStage<Void> retired =
                stopped == null ? CompletableFuture.completedFuture(null) : stopped.retired();
        return retired.thenCompose(
                        ignoredRetirement ->
                                CompletableFuture.allOf(
                                        current.stream()
                                                .map(
                                                        actor ->
                                                                notifyDisconnectedSafely(
                                                                        actor,
                                                                        timeout,
                                                                        deadline,
                                                                        forcedStop))
                                                .toArray(CompletableFuture[]::new)))
                .handle(
                        (ignored, error) ->
                                CompletableFuture.allOf(
                                                current.stream()
                                                        .map(this::removeBinding)
                                                        .map(CompletionStage::toCompletableFuture)
                                                        .toArray(CompletableFuture[]::new))
                                        .thenCompose(
                                                removed ->
                                                        error == null
                                                                ? CompletableFuture
                                                                        .<Void>completedFuture(null)
                                                                : CompletableFuture
                                                                        .<Void>failedFuture(error)))
                .thenCompose(Function.identity());
    }

    private StopRelocationState stopRelocationOwnerCore() {
        return inStateLane(
                () -> {
                    if (relocationStopped) return null;
                    relocationStopped = true;
                    // Pushes stop when the STREAM lane retires this Session's index entries;
                    // until then a push for the current binding is still submitted (§8.1).
                    CompletionStage<Void> retired = retireBoundSessionPushes();
                    List<HeldIngress> held = new ArrayList<>();
                    ingressGates.values().forEach(gate -> held.addAll(gate.detachHeld()));
                    ingressGates.clear();
                    bindingTransitions.clear();
                    List<SealTerminal> seals = List.copyOf(sealTerminals.values());
                    List<RouteFlight> routes = List.copyOf(routeFlights.values());
                    routeFlights.clear();
                    sealTerminals.clear();
                    routeTerminals.clear();
                    List<ZLinkSessionActor> disconnected = List.copyOf(bound);
                    return new StopRelocationState(held, seals, routes, disconnected, retired);
                });
    }

    private StopRelocationState stopFailedRelocationCore(
            SealTerminal timeoutTerminal, RouteFlight failedRoute) {
        return inStateLane(
                () -> {
                    if (relocationStopped
                            || (timeoutTerminal != null
                                    && (timeoutTerminal.deadline == null
                                            || timeoutTerminal.consumed()))
                            || (timeoutTerminal != null
                                    && sealTerminals.get(sealKey(timeoutTerminal.seal()))
                                            != timeoutTerminal)
                            || (failedRoute != null
                                    && routeFlights.get(relocationKey(failedRoute.command()))
                                            != failedRoute)) {
                        return null;
                    }
                    String actorId =
                            timeoutTerminal != null
                                    ? timeoutTerminal.seal().actor().actor().actorId()
                                    : failedRoute.command().actor().actorId();
                    var relocation =
                            timeoutTerminal != null
                                    ? timeoutTerminal.seal().relocation()
                                    : failedRoute.command().relocation();
                    failedRelocations.add(new SealRecordKey(relocation, actorId));
                    List<HeldIngress> held = new ArrayList<>();
                    IngressGate gate = ingressGates.get(actorId);
                    if (gate != null && relocation.equals(gate.seal)) {
                        held.addAll(gate.detachHeld());
                        ingressGates.remove(actorId, gate);
                    }
                    List<SealTerminal> seals =
                            sealTerminals.values().stream()
                                    .filter(
                                            terminal ->
                                                    terminal.seal()
                                                                    .actor()
                                                                    .actor()
                                                                    .actorId()
                                                                    .equals(actorId)
                                                            && terminal.seal()
                                                                    .relocation()
                                                                    .equals(relocation))
                                    .toList();
                    seals.forEach(terminal -> sealTerminals.remove(sealKey(terminal.seal())));
                    List<RouteFlight> routes =
                            routeFlights.values().stream()
                                    .filter(
                                            flight ->
                                                    flight.command()
                                                                    .actor()
                                                                    .actorId()
                                                                    .equals(actorId)
                                                            && flight.command()
                                                                    .relocation()
                                                                    .equals(relocation))
                                    .toList();
                    routes.forEach(
                            flight -> routeFlights.remove(relocationKey(flight.command()), flight));
                    bindingTransitions.remove(actorId);
                    return new StopRelocationState(
                            held,
                            seals,
                            routes,
                            List.of(),
                            CompletableFuture.completedFuture(null));
                });
    }

    private static void completeRelocationStop(StopRelocationState stopped, Throwable failure) {
        if (stopped != null) {
            failHeld(stopped.held(), failure);
            stopped.seals().forEach(seal -> seal.fail(failure));
            stopped.routes().forEach(route -> route.completion().completeExceptionally(failure));
        }
    }

    private record StopRelocationState(
            List<HeldIngress> held,
            List<SealTerminal> seals,
            List<RouteFlight> routes,
            List<ZLinkSessionActor> disconnected,
            CompletionStage<Void> retired) {}

    public CompletionStage<Void> retireBoundSessionPushes() {
        return pushRoutes.retireAll();
    }

    private static CompletableFuture<Void> notifyDisconnectedSafely(
            ZLinkSessionActor actor,
            Duration timeout,
            CompletableFuture<Void> deadline,
            CompletableFuture<Void> forcedStop) {
        try {
            if (forcedStop != null && forcedStop.isDone()) {
                return CompletableFuture.completedFuture(null);
            }
            return actor instanceof ZLinkBoundActor boundActor
                    ? boundActor
                            .notifyDisconnected(timeout, deadline, forcedStop)
                            .toCompletableFuture()
                    : actor.notifyDisconnected().toCompletableFuture();
        } catch (RuntimeException error) {
            return CompletableFuture.failedFuture(error);
        }
    }

    private CompletionStage<ZLinkSessionActor> bindBackendRef(
            ZLinkBackendActorRef ref, ActorRef target, long started) {
        if (actors != null) {
            Optional<ZLinkActor> localActor = actors.localActor(ref.actorId());
            if (localActor.isPresent()) {
                ZLinkBackendActorRef localRef = actors.refFor(localActor.get());
                if (localRef.nodeRid().equals(ref.nodeRid())
                        && localRef.actorId().equals(ref.actorId())
                        && localRef.generation() == ref.generation()) {
                    return bindManagedAsyncCore(localActor.get(), started);
                }
            }
        }
        var attempt = pushRoutes.attempt();
        return replaceBinding(
                target,
                attempt,
                () -> {
                    CompletionStage<Void> authorityReady =
                            actors == null
                                    ? CompletableFuture.completedFuture(null)
                                    : actors.prepareRemoteSessionBinding(target.meshName(), ref);
                    return authorityReady.thenCompose(
                            ignored -> {
                                attempt.requireActive();
                                ZLinkInternalSpotNode targetSpotNode =
                                        actorSpotNode(target.meshName());
                                ActorSlot allocatedActorSlot = allocateActorSlot();
                                return submitBinding(
                                                attempt,
                                                ref,
                                                allocatedActorSlot,
                                                targetSpotNode,
                                                ZLinkRequestCalls.remainingTimeout(
                                                        RELAY_SUBMIT_TIMEOUT, started, nanoTime))
                                        .thenApply(
                                                bindIgnored -> {
                                                    AtomicReference<ZLinkBoundActor> binding =
                                                            new AtomicReference<>();
                                                    long bindingGeneration =
                                                            currentRouteBindingGeneration(
                                                                    attempt, ref.actorId());
                                                    ZLinkBoundActor actor =
                                                            new ZLinkBoundActor(
                                                                    stream,
                                                                    sessionRid,
                                                                    ref,
                                                                    target.meshName(),
                                                                    Optional.empty(),
                                                                    actors,
                                                                    serializer,
                                                                    0,
                                                                    disconnectIdentity(
                                                                            targetSpotNode,
                                                                            bindingGeneration),
                                                                    allocatedActorSlot,
                                                                    null,
                                                                    true,
                                                                    defaultCodec,
                                                                    relayHeaders,
                                                                    flow,
                                                                    () ->
                                                                            isCurrentBinding(
                                                                                    binding.get()),
                                                                    operation ->
                                                                            admitIngress(
                                                                                    binding.get(),
                                                                                    operation),
                                                                    metadataPolicy,
                                                                    targetSpotNode);
                                                    binding.set(actor);
                                                    actor.setDrainSignal(drainSignal);
                                                    actor.setUnbindListener(
                                                            () -> removeBinding(actor));
                                                    return actor;
                                                });
                            });
                });
    }

    private CompletionStage<Void> submitBinding(
            ZLinkStreamBindingIndex.Attempt attempt,
            ZLinkBackendActorRef ref,
            ActorSlot slot,
            ZLinkInternalSpotNode actorSpotNode,
            Duration timeout) {
        var operation =
                stream.bindActor(
                        sessionRid, ref, slot.number(), slot.udpGeneration(), actorSpotNode);
        if (operation instanceof ZLinkBackendActorBindOperation.Prepared prepared) {
            return attempt.prepare(ref, prepared.generation())
                    .thenCompose(
                            ignored -> {
                                attempt.requireActive();
                                pendingInstallations.remove(ref.actorId());
                                var installation =
                                        prepared.submit(
                                                timeout, attempt::requireActive, attempt::observe);
                                return awaitInstallation(
                                        attempt, ref, prepared.generation(), installation);
                            });
        }
        long generation = stream.boundActorBindingGeneration(sessionRid, ref.actorId());
        return attempt.prepare(ref, generation)
                .thenCompose(
                        ignored -> {
                            attempt.requireActive();
                            String id = ref.actorId();
                            if (generation > 0) {
                                pendingInstallations.remove(id);
                                return awaitInstallation(
                                        attempt, ref, generation, operation.submit(timeout));
                            }
                            return installWithoutGeneration(attempt, id, slot, operation, timeout);
                        });
    }

    private CompletionStage<Void> installWithoutGeneration(
            ZLinkStreamBindingIndex.Attempt attempt,
            String id,
            ActorSlot slot,
            ZLinkBackendActorBindOperation operation,
            Duration timeout) {
        pendingInstallations.put(id, slot);
        CompletionStage<Void> installation;
        try {
            installation = operation.submit(timeout);
        } catch (RuntimeException | Error failure) {
            pendingInstallations.remove(id, slot);
            throw failure;
        }
        var generation =
                installation
                        .thenApply(ignored -> stream.boundActorBindingGeneration(sessionRid, id))
                        .handle(
                                (installed, failure) -> {
                                    boolean current = pendingInstallations.remove(id, slot);
                                    if (failure != null) throw new CompletionException(failure);
                                    return current ? installed : 0L;
                                });
        return attempt.track(
                        generation,
                        installed -> {
                            if (installed > 0) unbindNativeGeneration(id, installed);
                        })
                .thenApply(ignored -> null);
    }

    private CompletionStage<Void> awaitInstallation(
            ZLinkStreamBindingIndex.Attempt attempt,
            ZLinkBackendActorRef ref,
            long generation,
            CompletionStage<Void> installation) {
        return attempt.track(
                installation, ignored -> unbindNativeGeneration(ref.actorId(), generation));
    }

    private CompletionStage<Long> trackSessionBinding(
            ZLinkStreamBindingIndex.Attempt attempt,
            ZLinkActor actor,
            CompletionStage<Long> token) {
        return attempt.track(token, value -> actors.clearSessionBinding(actor, value));
    }

    private CompletionStage<ZLinkSessionActor> bindManagedAsyncCore(
            ZLinkActor actor, long started) {
        if (actors == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "managed actor binding requires an actor runtime"));
        }
        ZLinkBackendActorRef ref = actors.refFor(actor);
        ZLinkInternalSpotNode actorSpotNode = actorSpotNode(actor.context().meshName());
        var attempt = pushRoutes.attempt();
        return replaceBinding(
                new ActorRef(
                        ref.actorId(), ref.generation(), actor.context().meshName(), ref.nodeRid()),
                attempt,
                () -> {
                    ActorSlot actorSlot = allocateActorSlot();
                    CompletionStage<Void> nativeBinding =
                            nativeSessionRelayAttached
                                    ? submitBinding(
                                            attempt,
                                            ref,
                                            actorSlot,
                                            actorSpotNode,
                                            ZLinkRequestCalls.remainingTimeout(
                                                    RELAY_SUBMIT_TIMEOUT, started, nanoTime))
                                    : CompletableFuture.completedFuture(null);
                    return nativeBinding.thenCompose(
                            ignored -> {
                                long bindingGeneration =
                                        currentRouteBindingGeneration(attempt, ref.actorId());
                                ZLinkBoundSessionRuntime boundSession =
                                        new ZLinkBoundSessionRuntime(
                                                stream,
                                                actorSpotNode,
                                                sessionRid,
                                                ref.actorId(),
                                                serializer,
                                                actors,
                                                actor,
                                                actorSlot,
                                                defaultCodec,
                                                metadataPolicy);
                                RoutingId sourceNodeRid =
                                        nativeSessionRelayAttached
                                                ? actorSpotNode.routingId()
                                                : null;
                                RoutingId sourceSessionRid =
                                        nativeSessionRelayAttached ? sessionRid : null;
                                var token =
                                        sessionBinder.bind(
                                                actor,
                                                boundSession,
                                                sourceNodeRid,
                                                sourceSessionRid,
                                                attempt::requireActive);
                                return trackSessionBinding(attempt, actor, token)
                                        .thenApply(
                                                bindingToken -> {
                                                    AtomicReference<ZLinkBoundActor> binding =
                                                            new AtomicReference<>();
                                                    ZLinkBoundActor boundActor =
                                                            new ZLinkBoundActor(
                                                                    stream,
                                                                    sessionRid,
                                                                    ref,
                                                                    actor.context().meshName(),
                                                                    Optional.of(actor),
                                                                    actors,
                                                                    serializer,
                                                                    bindingToken,
                                                                    disconnectIdentity(
                                                                            actorSpotNode,
                                                                            bindingGeneration),
                                                                    actorSlot,
                                                                    localActorDispatcher,
                                                                    nativeSessionRelayAttached,
                                                                    defaultCodec,
                                                                    relayHeaders,
                                                                    flow,
                                                                    () ->
                                                                            isCurrentBinding(
                                                                                    binding.get()),
                                                                    operation ->
                                                                            admitIngress(
                                                                                    binding.get(),
                                                                                    operation),
                                                                    metadataPolicy,
                                                                    actorSpotNode);
                                                    binding.set(boundActor);
                                                    boundActor.setDrainSignal(drainSignal);
                                                    boundActor.setUnbindListener(
                                                            () -> removeBinding(boundActor));
                                                    boundSession.setRebindListener(
                                                            target ->
                                                                    recordNativeRebind(
                                                                            boundActor, target));
                                                    return boundActor;
                                                })
                                        .exceptionallyCompose(
                                                failure ->
                                                        rollbackNativeBinding(
                                                                ref.actorId(),
                                                                bindingGeneration,
                                                                failure));
                            });
                });
    }

    ZLinkInternalSpotNode actorSpotNode(String meshName) {
        ZLinkInternalSpotNode actorNode = actorSpotNodes.get(meshName);
        if (actorNode == null) {
            throw new ZLinkConfigurationException(
                    "Actor Mesh SpotNode is not configured: " + meshName);
        }
        return actorNode;
    }

    public CompletionStage<java.util.OptionalLong> refreshActorLease(
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            long leaseGeneration,
            java.util.function.BooleanSupplier publishBinding) {
        return onStateLane(
                () -> {
                    var route = bindingRoutes.get(actor.actorId());
                    if (relocationStopped
                            || failedRelocations.stream()
                                    .anyMatch(key -> key.actorId().equals(actor.actorId()))
                            || route == null
                            || route.objectGeneration() != actor.generation()
                            || !route.nodeRid().equals(actor.nodeRid())
                            || route.bindingGeneration() != bindingGeneration)
                        return java.util.OptionalLong.empty();
                    if (publishBinding.getAsBoolean()) {
                        bindingRoutes.put(actor.actorId(), route.withOwnerLease(leaseGeneration));
                        return java.util.OptionalLong.of(leaseGeneration);
                    }
                    return java.util.OptionalLong.of(route.ownerLeaseGeneration());
                });
    }

    void recordNativeRebind(ZLinkBoundActor actor, ZLinkBackendActorRef targetActor) {
        actor.rebindNativeActor(targetActor);
        inStateLane(
                () ->
                        bindingRoutes.computeIfPresent(
                                actor.actorId(),
                                (ignored, current) -> current.toNativeTarget(targetActor)));
    }

    boolean hasBindingTransition(String actorId) {
        return bindingTransitions.containsKey(actorId);
    }

    private record BindingTransition(
            ActorRef target, CompletableFuture<ZLinkSessionActor> result) {}

    private CompletionStage<ZLinkSessionActor> replaceBinding(
            ActorRef target,
            ZLinkStreamBindingIndex.Attempt attempt,
            Supplier<CompletionStage<ZLinkBoundActor>> createBinding) {
        String actorId = target.actorId();
        var transition = new BindingTransition(target, new CompletableFuture<>());
        var previous =
                inStateLane(
                        () -> {
                            var current = bindingTransitions.get(actorId);
                            if (current != null && current.target().equals(target)) return current;
                            bindingTransitions.put(actorId, transition);
                            return current;
                        });
        if (previous != null && previous.target().equals(target)) {
            return previous.result().copy();
        }
        var result = transition.result();
        // Discard interrupts the pending step. The transition waits for rollback.
        attempt.observe(result);
        CompletionStage<Void> ready =
                previous == null
                        ? CompletableFuture.completedFuture(null)
                        : previous.result()
                                .handleAsync(
                                        (ignored, failure) -> null,
                                        ZLinkExecutionSubmission.infrastructureExecutor());
        result.whenComplete((actor, failure) -> bindingTransitions.remove(actorId, transition));
        ready.thenCompose(
                        ignored -> {
                            attempt.requireActive();
                            var existing =
                                    find(actorId).filter(actor -> target.equals(actor.ref()));
                            if (existing.isPresent()) {
                                return CompletableFuture.completedFuture(existing.orElseThrow());
                            }
                            return installReplacement(actorId, attempt, createBinding)
                                    .thenApply(actor -> (ZLinkSessionActor) actor);
                        })
                .whenComplete(
                        (actor, failure) -> {
                            if (failure == null) result.complete(actor);
                            else result.completeExceptionally(failure);
                        });
        return result;
    }

    private CompletionStage<ZLinkBoundActor> installReplacement(
            String actorId,
            ZLinkStreamBindingIndex.Attempt attempt,
            Supplier<CompletionStage<ZLinkBoundActor>> createBinding) {
        List<ZLinkBoundActor> previous =
                bound.stream()
                        .filter(existing -> existing.actorId().equals(actorId))
                        .map(ZLinkBoundActor.class::cast)
                        .toList();
        attempt.requireActive();
        var created = createBinding.get();
        return created.thenCompose(
                actor ->
                        created.thenRun(attempt::requireActive)
                                .thenCompose(ignored -> removePrevious(previous))
                                .thenCompose(
                                        ignored ->
                                                stateLane.runNowOrQueue(
                                                        () -> {
                                                            attempt.requireActive();
                                                            var cleanup =
                                                                    installBindingOnLane(actor);
                                                            return new BindingAdmission(
                                                                    cleanup, announceBound(actor));
                                                        }))
                                .thenCompose(
                                        admission -> {
                                            finishBindingInstall(actor, admission.cleanup());
                                            return attempt.track(admission.terminal());
                                        })
                                .thenCompose(
                                        ignored ->
                                                stateLane.runNowOrQueue(
                                                        () -> {
                                                            attempt.requireActive();
                                                            stream.publishBoundActor(
                                                                    sessionRid, actor.actorId());
                                                            return null;
                                                        }))
                                .thenCompose(ignored -> publishBinding(attempt, actor))
                                .thenApply(ignored -> actor)
                                .exceptionallyCompose(failure -> rollbackBinding(actor, failure)));
    }

    private CompletionStage<Void> removePrevious(List<ZLinkBoundActor> previous) {
        return CompletableFuture.allOf(
                previous.stream()
                        .map(this::removeBinding)
                        .map(CompletionStage::toCompletableFuture)
                        .toArray(CompletableFuture<?>[]::new));
    }

    private record BindingAdmission(BindingCleanup cleanup, CompletionStage<Void> terminal) {}

    private CompletionStage<ZLinkBoundActor> rollbackBinding(
            ZLinkBoundActor actor, Throwable failure) {
        // Physical close retires egress before accepted packets drain. The disconnect snapshot
        // owns notification and unbind for actors already installed when egress closed (§7).
        if (pushRoutes.retired() && actor.ownedByDisconnect()) {
            return CompletableFuture.failedFuture(failure);
        }
        return removeBinding(actor)
                .handle(
                        (ignored, cleanupFailure) -> {
                            if (cleanupFailure != null && cleanupFailure != failure) {
                                failure.addSuppressed(cleanupFailure);
                            }
                            return null;
                        })
                .thenCompose(
                        ignored ->
                                rollbackNativeBinding(
                                        actor.actorId(), actor.bindingGeneration(), failure));
    }

    private CompletionStage<ZLinkBoundActor> rollbackNativeBinding(
            String id, long generation, Throwable failure) {
        return unbindNativeGeneration(id, generation)
                .handle(
                        (ignored, cleanupFailure) -> {
                            if (cleanupFailure != null && cleanupFailure != failure) {
                                failure.addSuppressed(cleanupFailure);
                            }
                            return failure;
                        })
                .thenCompose(
                        primaryFailure ->
                                CompletableFuture.<ZLinkBoundActor>failedFuture(primaryFailure));
    }

    private CompletionStage<Void> unbindNativeGeneration(String id, long generation) {
        if (!nativeSessionRelayAttached
                || stream.boundActorBindingGeneration(sessionRid, id) != generation) {
            return CompletableFuture.completedFuture(null);
        }
        return stream.unbindActor(sessionRid, id, generation).submit(RELAY_SUBMIT_TIMEOUT);
    }

    private CompletionStage<Void> publishBinding(
            ZLinkStreamBindingIndex.Attempt attempt, ZLinkBoundActor actor) {
        return attempt.publish(
                actor.actorId(),
                actor.ref().objectGeneration(),
                actor.bindingGeneration(),
                actor.actorSlot(),
                actor.udpGeneration());
    }

    private ActorSlot allocateActorSlot() {
        return inStateLane(
                () -> {
                    if (nextActorSlot > ZLinkBoundActor.MAX_ACTOR_SLOT) {
                        throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                "Session Actor slots are exhausted");
                    }
                    // A slot is issued once per physical Session.
                    return new ActorSlot(nextActorSlot++, 1);
                });
    }

    record ActorSlot(int number, int udpGeneration) {}

    private CompletionStage<Void> announceBound(ZLinkBoundActor actor) {
        int slot = actor.actorSlot();
        byte[] bound = ZLinkStreamActorControl.bound(slot, actor.actorId());
        byte[] generation = ZLinkStreamActorControl.generation(slot, actor.udpGeneration());
        Message boundBody = Message.from(bound);
        Message generationBody = Message.from(generation);
        try {
            return stream.admitActorBound(
                            sessionRid,
                            actorControl(ZLinkStreamActorControl.BOUND),
                            boundBody,
                            actorControl(ZLinkStreamActorControl.GENERATION),
                            generationBody)
                    .whenComplete(
                            (ignored, failure) -> {
                                boundBody.close();
                                generationBody.close();
                            });
        } catch (RuntimeException failure) {
            boundBody.close();
            generationBody.close();
            return CompletableFuture.failedFuture(failure);
        } catch (Error failure) {
            boundBody.close();
            generationBody.close();
            throw failure;
        }
    }

    private void announceUnbound(ZLinkBoundActor actor) {
        submitActorControl(
                        ZLinkStreamActorControl.UNBOUND,
                        ZLinkStreamActorControl.unbound(actor.actorSlot()))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                LOGGER.log(
                                        Level.WARNING, "Actor unbound submission failed", failure);
                            }
                        });
    }

    private static ZLinkStreamHeader actorControl(String name) {
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.CONTROL,
                ZLinkStreamCodec.RAW,
                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                Optional.empty(),
                name,
                Map.of());
    }

    private CompletionStage<Void> submitActorControl(String name, byte[] payload) {
        ZLinkStreamHeader header = actorControl(name);
        Message body = Message.from(payload);
        try {
            CompletionStage<Void> submission = stream.sendAsync(sessionRid, header, List.of(body));
            return submission.whenComplete((ignored, failure) -> body.close());
        } catch (RuntimeException failure) {
            body.close();
            return CompletableFuture.failedFuture(failure);
        }
    }

    private long currentRouteBindingGeneration(
            ZLinkStreamBindingIndex.Attempt attempt, String actorId) {
        long generation =
                nativeSessionRelayAttached
                        ? stream.boundActorBindingGeneration(sessionRid, actorId)
                        : 0;
        if (generation <= 0) {
            generation = bindingGenerations.getAsLong();
            if (generation <= 0) {
                throw new ZLinkConfigurationException("Session binding generation is exhausted");
            }
        }
        attempt.verifyGeneration(generation);
        return generation;
    }

    private BindingCleanup installBindingOnLane(ZLinkBoundActor actor) {
        ActorRef current = actor.ref();
        long bindingGeneration = actor.bindingGeneration();
        List<HeldIngress> abandoned = List.of();
        SealTerminal abandonedSeal = null;
        if (relocationStopped || !failedRelocations.isEmpty()) {
            throw new ZLinkConfigurationException(
                    "Session is closed while installing an Actor binding");
        }
        bound.add(actor);
        bindingRoutes.put(
                actor.actorId(),
                new StoredBindingRoute(
                        current.actorId(),
                        current.objectGeneration(),
                        current.meshName(),
                        current.nodeRid(),
                        bindingGeneration,
                        0));
        IngressGate previous =
                ingressGates.put(
                        actor.actorId(),
                        new IngressGate(current.objectGeneration(), bindingGeneration));
        if (previous != null) {
            abandoned = previous.detachHeld();
            if (previous.seal != null) {
                SealTerminal terminal =
                        sealTerminals.get(new SealRecordKey(previous.seal, actor.actorId()));
                if (terminal != null && !terminal.consumed()) {
                    terminal.consume();
                    abandonedSeal = terminal;
                }
            }
            removeSealRecords(actor.actorId());
        }
        return new BindingCleanup(abandoned, abandonedSeal);
    }

    private void finishBindingInstall(ZLinkBoundActor actor, BindingCleanup cleanup) {
        failHeld(
                cleanup.held(),
                new ZLinkConfigurationException(
                        "Session binding changed while relocation ingress was held: "
                                + actor.actorId()));
        if (cleanup.seal() != null) {
            cleanup.seal()
                    .fail(
                            new ZLinkConfigurationException(
                                    "Session binding changed before relocation seal drained: "
                                            + actor.actorId()));
        }
    }

    private CompletionStage<Void> removeBinding(ZLinkSessionActor actor) {
        return removeBindingCore(actor).thenApply(ignored -> null);
    }

    private CompletionStage<Boolean> removeBindingCore(ZLinkSessionActor actor) {
        return stateLane
                .runNowOrQueue(
                        () -> {
                            if (!bound.remove(actor)) {
                                return null;
                            }
                            List<HeldIngress> abandoned = List.of();
                            SealTerminal abandonedSeal = null;
                            boolean replacementExists =
                                    bound.stream()
                                            .anyMatch(
                                                    candidate ->
                                                            candidate
                                                                    .actorId()
                                                                    .equals(actor.actorId()));
                            CompletionStage<Void> retired = CompletableFuture.completedFuture(null);
                            if (!replacementExists) {
                                StoredBindingRoute route = bindingRoutes.remove(actor.actorId());
                                if (route != null) {
                                    retired =
                                            pushRoutes.retire(
                                                    actor.actorId(), route.bindingGeneration());
                                }
                                IngressGate removed = ingressGates.remove(actor.actorId());
                                if (removed != null) {
                                    abandoned = removed.detachHeld();
                                    if (removed.seal != null) {
                                        SealTerminal terminal =
                                                sealTerminals.get(
                                                        new SealRecordKey(
                                                                removed.seal, actor.actorId()));
                                        if (terminal != null && !terminal.consumed()) {
                                            terminal.consume();
                                            abandonedSeal = terminal;
                                        }
                                    }
                                }
                                removeSealRecords(actor.actorId());
                            }
                            return new BindingRemoval(
                                    new BindingCleanup(abandoned, abandonedSeal), retired);
                        })
                .thenCompose(
                        removal ->
                                removal == null
                                        ? CompletableFuture.completedFuture(false)
                                        : removal.retired()
                                                .thenCompose(
                                                        ignored ->
                                                                finishRemoval(
                                                                        actor, removal.cleanup()))
                                                .thenApply(ignored -> true))
                .whenComplete(
                        (ignored, failure) -> {
                            // Callers may discard the stage, so report failures here.
                            if (failure != null) {
                                LOGGER.log(Level.WARNING, "Actor binding cleanup failed", failure);
                            }
                        });
    }

    public CompletionStage<Boolean> unbindActorForDestroy(
            ZLinkBackendActorRef actorRef, long bindingGeneration) {
        Objects.requireNonNull(actorRef, "actorRef");
        return onStateLane(
                        () -> {
                            StoredBindingRoute route = bindingRoutes.get(actorRef.actorId());
                            if (route == null
                                    || route.objectGeneration() != actorRef.generation()
                                    || !route.nodeRid().equals(actorRef.nodeRid())
                                    || route.bindingGeneration() != bindingGeneration) {
                                return null;
                            }
                            return bound.stream()
                                    .filter(ZLinkBoundActor.class::isInstance)
                                    .map(ZLinkBoundActor.class::cast)
                                    .filter(
                                            candidate ->
                                                    candidate
                                                            .ref()
                                                            .actorId()
                                                            .equals(actorRef.actorId()))
                                    .filter(
                                            candidate ->
                                                    candidate.ref().objectGeneration()
                                                            == actorRef.generation())
                                    .filter(
                                            candidate ->
                                                    candidate
                                                            .ref()
                                                            .nodeRid()
                                                            .equals(actorRef.nodeRid()))
                                    .filter(
                                            candidate ->
                                                    candidate.bindingGeneration()
                                                            == bindingGeneration)
                                    .findFirst()
                                    .orElse(null);
                        })
                .thenCompose(
                        binding ->
                                binding == null
                                        ? CompletableFuture.completedFuture(false)
                                        : removeBindingCore(binding)
                                                .thenCompose(
                                                        removed ->
                                                                removed
                                                                        ? unbindNativeGeneration(
                                                                                        actorRef
                                                                                                .actorId(),
                                                                                        bindingGeneration)
                                                                                .thenApply(
                                                                                        ignored ->
                                                                                                true)
                                                                        : CompletableFuture
                                                                                .completedFuture(
                                                                                        false)));
    }

    private CompletionStage<Void> finishRemoval(ZLinkSessionActor actor, BindingCleanup cleanup) {
        return stateLane
                .runNowOrQueue(() -> relocationStopped)
                .thenAccept(
                        stopped -> {
                            if (!stopped) announceUnbound((ZLinkBoundActor) actor);
                            failHeld(
                                    cleanup.held(),
                                    new ZLinkConfigurationException(
                                            "bound Actor was removed while relocation ingress was"
                                                    + " held: "
                                                    + actor.actorId()));
                            if (cleanup.seal() != null) {
                                cleanup.seal()
                                        .fail(
                                                new ZLinkConfigurationException(
                                                        "bound Actor was removed before relocation"
                                                                + " seal drained: "
                                                                + actor.actorId()));
                            }
                        });
    }

    private record BindingCleanup(List<HeldIngress> held, SealTerminal seal) {}

    private record BindingRemoval(BindingCleanup cleanup, CompletionStage<Void> retired) {}

    /**
     * Accepts one Session-to-Actor ingress record or holds it behind the relocation seal. This
     * method and command 42 use the Session owner turn, so the ACK high-water cannot race a
     * post-seal relay into the captured prefix.
     */
    private CompletionStage<Void> admitIngress(
            ZLinkBoundActor actor, LongFunction<CompletionStage<Void>> operation) {
        Objects.requireNonNull(operation, "operation");
        IngressAdmissionState admission =
                inStateLane(
                        () -> {
                            IngressGate gate = ingressGates.get(actor.actorId());
                            if (!isCurrentBinding(actor)
                                    || !bindingRoutes.containsKey(actor.actorId())
                                    || gate == null) {
                                return null;
                            }
                            if (gate.seal != null) {
                                CompletableFuture<Void> held = new CompletableFuture<>();
                                gate.held.addLast(new HeldIngress(actor, operation, held));
                                return new IngressAdmissionState(null, held);
                            }
                            long accepted = allocateIngressSequence(gate);
                            gate.activeIngress++;
                            CompletionStage<Void> submission = invokeIngress(operation, accepted);
                            return new IngressAdmissionState(gate, submission);
                        });
        if (admission == null) {
            return CompletableFuture.failedFuture(new RelayBindingUnavailable(actor.actorId()));
        }
        if (admission.gate() != null) {
            admission
                    .submission()
                    .whenComplete((ignored, failure) -> completeIngress(actor, admission.gate()));
        }
        return admission.submission();
    }

    static final class RelayBindingUnavailable extends ZLinkFrameworkException {
        RelayBindingUnavailable(String actorId) {
            super(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Session ingress binding state is unavailable: " + actorId);
        }
    }

    private record IngressAdmissionState(IngressGate gate, CompletionStage<Void> submission) {}

    private long allocateIngressSequence(IngressGate gate) {
        long sequence = stream.allocateBoundSessionIngressSequence();
        if (sequence == 0) {
            if (nextFallbackIngressSequence <= 0 || nextFallbackIngressSequence == Long.MAX_VALUE) {
                throw new ZLinkConfigurationException("Session ingress sequence is exhausted");
            }
            sequence = nextFallbackIngressSequence++;
        }
        return gate.accept(sequence);
    }

    private void completeIngress(ZLinkBoundActor actor, IngressGate admittedGate) {
        SealTerminal drained =
                inStateLane(
                        () -> {
                            SealTerminal candidateDrained = null;
                            if (ingressGates.get(actor.actorId()) == admittedGate
                                    && admittedGate.activeIngress > 0) {
                                admittedGate.activeIngress--;
                                if (admittedGate.activeIngress == 0 && admittedGate.seal != null) {
                                    SealTerminal terminal =
                                            sealTerminals.get(
                                                    new SealRecordKey(
                                                            admittedGate.seal, actor.actorId()));
                                    if (terminal != null
                                            && !terminal.completion().isDone()
                                            && !terminal.consumed()) {
                                        candidateDrained = terminal;
                                    }
                                }
                            }
                            return candidateDrained;
                        });
        if (drained != null) {
            drained.completeSealed();
        }
    }

    private static CompletionStage<Void> invokeIngress(
            LongFunction<CompletionStage<Void>> operation, long sourceSessionSequence) {
        try {
            return Objects.requireNonNull(
                    operation.apply(sourceSessionSequence), "Session ingress operation stage");
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private void resumeHeld(List<HeldIngress> held) {
        CompletionStage<Void> tail = CompletableFuture.completedFuture(null);
        for (HeldIngress pending : held) {
            tail =
                    tail.handle((ignored, failure) -> null)
                            .thenComposeAsync(
                                    ignored -> admitIngress(pending.actor(), pending.operation()),
                                    ZLinkExecutionSubmission.infrastructureExecutor())
                            .whenComplete(
                                    (ignored, failure) -> {
                                        if (failure == null) {
                                            pending.result().complete(null);
                                        } else {
                                            pending.result().completeExceptionally(failure);
                                        }
                                    });
        }
    }

    private static void failHeld(List<HeldIngress> held, Throwable failure) {
        held.forEach(pending -> pending.result().completeExceptionally(failure));
    }

    private ZLinkBoundActor currentBoundActor(String actorId) {
        return bound.stream()
                .filter(candidate -> candidate.actorId().equals(actorId))
                .map(ZLinkBoundActor.class::cast)
                .findFirst()
                .orElseThrow(
                        () ->
                                new ZLinkConfigurationException(
                                        "bound Actor is unavailable: " + actorId));
    }

    /**
     * Applies command 42 to this Session's current binding of the command's ActorId (Session-Actor
     * binding §8.3). The Session owner ({@code ZLinkStreamRuntime}) routes the command here only
     * when this Session holds that ActorId's current binding.
     *
     * <p>The stage completes with {@code sealed}, with {@code bindingAbsent} when the binding
     * disappeared before this turn, or with {@code null} when the command duplicates a closed
     * record and must not be answered. A mismatch completes exceptionally.
     */
    public CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed>
            applyRelocationSealCommand(ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        return onStateLane(() -> applyRelocationSealCommandCore(command))
                .thenCompose(stage -> stage);
    }

    /** Returns the binding generation of this Session's current binding of {@code actorId}. */
    public java.util.OptionalLong boundBindingGeneration(String actorId) {
        StoredBindingRoute route = bindingRoutes.get(actorId);
        return route == null
                ? java.util.OptionalLong.empty()
                : java.util.OptionalLong.of(route.bindingGeneration());
    }

    private CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed>
            applyRelocationSealCommandCore(ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        Objects.requireNonNull(command, "command");
        String actorId = command.actor().actor().actorId();
        SealTerminal recorded = sealTerminals.get(sealKey(command));
        if (recorded != null) {
            if (!recorded.seal().equals(command)) {
                return CompletableFuture.failedFuture(
                        new ZLinkConfigurationException(
                                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                "Session relocation seal changed fields of the recorded"
                                        + " command 42: "
                                        + actorId));
            }
            if (recorded.consumed()) {
                LOGGER.warning(
                        "late_session_relocation_seal actor="
                                + actorId
                                + " relocation="
                                + command.relocation());
                return CompletableFuture.completedFuture(null);
            }
            return recorded.completion();
        }
        StoredBindingRoute observed = bindingRoutes.get(actorId);
        IngressGate gate = ingressGates.get(actorId);
        if (relocationStopped
                || failedRelocations.contains(sealKey(command))
                || observed == null
                || gate == null) {
            return CompletableFuture.completedFuture(
                    ZLinkServiceM6BWireCodec.SessionRelocationSealed.replyTo(
                            command,
                            ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT));
        }
        if (!sessionRid.equals(command.session().sessionRid())
                || !sealFenceMatches(command, observed)
                || gate.objectGeneration != command.actor().actor().generation()
                || gate.bindingGeneration != command.session().bindingGeneration()
                || command.actor().ownerLeaseGeneration() < observed.ownerLeaseGeneration()) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "Session relocation seal fence differs from the current "
                                    + "binding: "
                                    + actorId));
        }
        if (gate.seal != null) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "Session binding is already sealed by another relocation: " + actorId));
        }
        removeSealRecords(actorId);
        long installedNanos = relocationDiagnosticNanos();
        gate.seal = command.relocation();
        SealTerminal installed =
                new SealTerminal(
                        command,
                        ZLinkServiceM6BWireCodec.SessionRelocationSealed.replyTo(
                                command,
                                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED),
                        installedNanos);
        sealTerminals.put(sealKey(command), installed);
        installed.armDeadline(() -> expireRelocationSeal(installed), sessionRelocationSealTimeout);
        logRelocationSeal(installed, "seal_installed");
        if (ingressDrainedCore(command)) {
            installed.completeSealed();
        }
        return installed.completion();
    }

    private void removeSealRecords(String actorId) {
        sealTerminals.keySet().removeIf(key -> key.actorId().equals(actorId));
    }

    void expireRelocationSeal(SealTerminal terminal) {
        //  Spec 32-framework-error-model:38 — a live operation past its deadline
        //  is DeadlineExceeded, not a configuration error.
        RuntimeException failure =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        "Session relocation route update timed out: "
                                + terminal.seal().actor().actor().actorId());
        closeRelocationSession(failure, terminal, null);
    }

    private void closeRelocationSession(
            Throwable failure, SealTerminal timeoutTerminal, RouteFlight failedRoute) {
        String reason = timeoutTerminal != null ? "seal_timeout" : "route_apply_failed";
        StopRelocationState stopped = stopFailedRelocationCore(timeoutTerminal, failedRoute);
        if (stopped == null) {
            return;
        }
        completeRelocationStop(stopped, failure);
        stopped.retired()
                .whenComplete(
                        (ignored, retirementFailure) -> {
                            if (retirementFailure != null) failure.addSuppressed(retirementFailure);
                            logRelocationSealClose(stopped, timeoutTerminal, failedRoute, reason);
                            closeSession.accept(failure);
                        });
    }

    private void logRelocationSealClose(
            StopRelocationState stopped,
            SealTerminal timeoutTerminal,
            RouteFlight failedRoute,
            String reason) {
        try {
            if (!LOGGER.isLoggable(Level.FINE)) return;
            SealTerminal diagnosticSeal =
                    stopped.seals().stream()
                            .filter(
                                    terminal ->
                                            timeoutTerminal != null
                                                    ? terminal == timeoutTerminal
                                                    : failedRoute != null
                                                            && sealKey(terminal.seal())
                                                                    .equals(
                                                                            sealKey(
                                                                                    failedRoute
                                                                                            .command())))
                            .findFirst()
                            .orElse(null);
            logRelocationSeal(diagnosticSeal, reason);
        } catch (RuntimeException ignored) {
            // Diagnostics must never interfere with session termination.
        }
    }

    private void logRelocationSeal(SealTerminal terminal, String reason) {
        try {
            if (!LOGGER.isLoggable(Level.FINE)
                    || terminal == null
                    || terminal.installedNanos() == Long.MIN_VALUE) return;
            ZLinkServiceM6BWireCodec.SessionRelocationSeal seal = terminal.seal();
            String actorId = seal.actor().actor().actorId();
            long elapsedMs =
                    TimeUnit.NANOSECONDS.toMillis(nanoTime.getAsLong() - terminal.installedNanos());
            LOGGER.log(
                    Level.FINE,
                    () ->
                            "utc="
                                    + Instant.now()
                                    + " actorId="
                                    + actorId
                                    + " bindingGeneration="
                                    + seal.session().bindingGeneration()
                                    + " sessionRid="
                                    + sessionRid
                                    + " reason="
                                    + reason
                                    + " elapsedMs="
                                    + elapsedMs);
        } catch (RuntimeException ignored) {
            // Diagnostic failures must not change Session termination or cleanup.
        }
    }

    private long relocationDiagnosticNanos() {
        try {
            return LOGGER.isLoggable(Level.FINE) ? nanoTime.getAsLong() : Long.MIN_VALUE;
        } catch (RuntimeException ignored) {
            return Long.MIN_VALUE;
        }
    }

    private boolean ingressDrainedCore(ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        IngressGate gate = ingressGates.get(command.actor().actor().actorId());
        return gate != null && command.relocation().equals(gate.seal) && gate.activeIngress == 0;
    }

    public CompletionStage<Void> closeCurrentBinding(
            ZLinkServiceM6BWireCodec.BoundSessionClose request,
            java.util.function.BooleanSupplier matchesPhysicalSession,
            IntFunction<CompletionStage<Void>> close) {
        return closeCurrentBinding(
                request,
                matchesPhysicalSession,
                () -> true,
                (actorSlot, ignoredPending) -> close.apply(actorSlot));
    }

    public CompletionStage<Void> closeCurrentBinding(
            ZLinkServiceM6BWireCodec.BoundSessionClose request,
            BooleanSupplier matchesPhysicalSession,
            BooleanSupplier requestPending,
            BiFunction<Integer, BooleanSupplier, CompletionStage<Void>> close) {
        return pushRoutes.close(
                request,
                matchesPhysicalSession,
                requestPending,
                () -> {
                    var route = bindingRoutes.get(request.actorId());
                    if (route == null
                            || route.objectGeneration() != request.objectGeneration()
                            || route.bindingGeneration()
                                    != request.session().retiredBindingGeneration()) {
                        throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "The requested session binding is no longer current");
                    }
                    return close.apply(
                            currentBoundActor(request.actorId()).actorSlot(), requestPending);
                });
    }

    public CompletionStage<Void> unbindCurrentBinding(
            ZLinkServiceM6BWireCodec.BoundSessionUnbound request,
            BooleanSupplier matchesPhysicalSession) {
        return pushRoutes.unbind(
                request,
                matchesPhysicalSession,
                () ->
                        stateLane
                                .runNowOrQueue(
                                        () -> {
                                            var route = bindingRoutes.get(request.actorId());
                                            if (route == null
                                                    || route.objectGeneration()
                                                            != request.objectGeneration()
                                                    || route.bindingGeneration()
                                                            != request.session()
                                                                    .retiredBindingGeneration()) {
                                                return null;
                                            }
                                            return bound.stream()
                                                    .filter(
                                                            candidate ->
                                                                    candidate
                                                                            .actorId()
                                                                            .equals(
                                                                                    request
                                                                                            .actorId()))
                                                    .findFirst()
                                                    .orElse(null);
                                        })
                                .thenCompose(
                                        binding ->
                                                binding == null
                                                        ? CompletableFuture.completedFuture(null)
                                                        : removeBindingCore(binding)
                                                                .thenApply(ignored -> null)));
    }

    /**
     * Admits command 36 by current binding identity and submits it to the physical STREAM owner.
     * Session-Actor binding §8.1 seals ingress only; outbound pushes never wait for command 44.
     */
    public CompletionStage<Boolean> acceptBoundSessionSendAsync(
            ZLinkServiceM6BWireCodec.BoundSessionSend command,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
        return bindingIndex.submit(command, payload);
    }

    private boolean sealFenceMatches(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal command, StoredBindingRoute observed) {
        if (observed == null) {
            return false;
        }
        var actor = command.actor();
        boolean storedRouteMatches =
                observed.bindingGeneration() == command.session().bindingGeneration()
                        && observed.objectGeneration() == actor.actor().generation()
                        && observed.nodeRid().equals(actor.actor().nodeRid());
        return storedRouteMatches;
    }

    //  Session owner가 seal을 대조할 때 쓰는 값만 본다 — Session과 Actor binding 8.1
    //  "Session owner는 다음 값만 검증한다": 현재 Session identity와 SessionRid, 현재
    //  binding generation과 ActorId/ObjectGeneration, 같은 relocation인지 구분하는
    //  relocation identity. coordinator identity는 transport가 검증하는 wire fence이므로
    //  여기서 다시 대조하지 않는다.
    private static boolean sealMatchesRoute(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal seal,
            ZLinkServiceM6BWireCodec.SessionRelocationRoute route) {
        return seal.relocation().equals(route.relocation())
                && seal.session().equals(route.session())
                && seal.actor().actor().actorId().equals(route.actor().actorId())
                && seal.actor().actor().generation() == route.actor().generation();
    }

    static final class SealTerminal {
        private final ZLinkServiceM6BWireCodec.SessionRelocationSeal seal;
        private final ZLinkServiceM6BWireCodec.SessionRelocationSealed sealed;
        private final long installedNanos;
        private final CompletableFuture<ZLinkServiceM6BWireCodec.SessionRelocationSealed>
                completion = new CompletableFuture<>();
        private final CompletableFuture<Void> drained = new CompletableFuture<>();
        private boolean consumed;
        private CompletableFuture<Void> deadline;

        private SealTerminal(
                ZLinkServiceM6BWireCodec.SessionRelocationSeal seal,
                ZLinkServiceM6BWireCodec.SessionRelocationSealed sealed,
                long installedNanos) {
            this.seal = seal;
            this.sealed = sealed;
            this.installedNanos = installedNanos;
        }

        private long installedNanos() {
            return installedNanos;
        }

        private ZLinkServiceM6BWireCodec.SessionRelocationSeal seal() {
            return seal;
        }

        private ZLinkServiceM6BWireCodec.SessionRelocationSealed sealed() {
            return sealed;
        }

        private CompletableFuture<ZLinkServiceM6BWireCodec.SessionRelocationSealed> completion() {
            return completion;
        }

        private boolean consumed() {
            return consumed;
        }

        private void consume() {
            consume(List.of());
        }

        private void consume(List<HeldIngress> held) {
            consumed = true;
            cancelDeadline();
            CompletableFuture.allOf(
                            held.stream()
                                    .map(HeldIngress::result)
                                    .toArray(CompletableFuture[]::new))
                    .whenComplete((ignored, failure) -> drained.complete(null));
        }

        private void completeSealed() {
            completion.completeAsync(
                    () -> sealed, ZLinkExecutionSubmission.infrastructureExecutor());
        }

        private void armDeadline(Runnable expiration, Duration timeout) {
            if (deadline == null && !consumed) {
                deadline = ZLinkActorRetryScheduler.scheduleAfter(expiration, timeout);
            }
        }

        private void cancelDeadline() {
            if (deadline != null) {
                deadline.cancel(false);
                deadline = null;
            }
        }

        private void fail(Throwable failure) {
            cancelDeadline();
            drained.complete(null);
            completion.completeExceptionally(failure);
        }
    }

    private record SealRecordKey(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation, String actorId) {}

    private static SealRecordKey sealKey(ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        return new SealRecordKey(command.relocation(), command.actor().actor().actorId());
    }

    private static SealRecordKey sealKey(ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        return new SealRecordKey(command.relocation(), command.actor().actorId());
    }

    private record SessionRelocationKey(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation,
            String actorId,
            long objectGeneration,
            RoutingId sessionRid,
            long bindingGeneration) {}

    private static SessionRelocationKey relocationKey(
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        return new SessionRelocationKey(
                command.relocation(),
                command.actor().actorId(),
                command.actor().generation(),
                command.session().sessionRid(),
                command.session().bindingGeneration());
    }

    private record RouteTerminal(ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {}

    private record RouteFlight(
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command,
            StoredBindingRoute sourceRoute,
            RelocationRouteUpdate update,
            ZLinkBoundActor actor,
            ZLinkBackendActorRef targetActor,
            CompletableFuture<Void> completion) {}

    private CompletionStage<Void> cachedRouteTerminalCore(
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        RouteTerminal terminal = routeTerminals.get(relocationKey(command));
        if (terminal == null) {
            return null;
        }
        if (!terminal.command().equals(command)) {
            return protocolRouteConflict(
                    "Session relocation route conflicts with the recorded "
                            + "command 44 terminal");
        }
        return CompletableFuture.completedFuture(null);
    }

    private void recordRouteTerminalLocked(
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        SessionRelocationKey key = relocationKey(command);
        RouteTerminal existing = routeTerminals.get(key);
        if (existing != null) {
            if (!existing.command().equals(command)) {
                throw new ZLinkConfigurationException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "Session relocation route raced a conflicting command 44");
            }
            return;
        }
        if (routeTerminals.size() >= ROUTE_TERMINAL_CAPACITY) {
            var iterator = routeTerminals.entrySet().iterator();
            if (iterator.hasNext()) {
                iterator.next();
                iterator.remove();
            }
        }
        routeTerminals.put(key, new RouteTerminal(command));
    }

    public CompletionStage<Void> applyRelocationRouteCommand(
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        return applyRelocationRouteCommand(actors == null ? null : actors.meshName(), command);
    }

    public CompletionStage<Void> applyRelocationRouteCommand(
            String targetMeshName, ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        return onStateLane(() -> applyRelocationRouteCommandCore(targetMeshName, command))
                .thenCompose(stage -> stage);
    }

    private CompletionStage<Void> applyRelocationRouteCommandCore(
            String targetMeshName, ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        Objects.requireNonNull(command, "command");
        if (!sessionRid.equals(command.session().sessionRid())) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "Session relocation route command does not target this Session"));
        }
        if (failedRelocations.contains(sealKey(command))) {
            LOGGER.warning("late_session_route_update session=" + command.session().sessionRid());
            return CompletableFuture.completedFuture(null);
        }
        if (relocationStopped) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException("Session relocation owner is stopped"));
        }
        CompletionStage<Void> cached = cachedRouteTerminalCore(command);
        if (cached != null) {
            return cached;
        }
        SessionRelocationKey key = relocationKey(command);
        RouteFlight active = routeFlights.get(key);
        if (active != null) {
            if (!active.command().equals(command)) {
                return protocolRouteConflict("command 44 conflicts with an in-flight route update");
            }
            return active.completion();
        }
        if (command.action() != ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT) {
            return applyRelocationAbortCore(command);
        }
        StoredBindingRoute observed = bindingRoutes.get(command.actor().actorId());
        SealTerminal seal = sealTerminals.get(sealKey(command));
        if (observed == null
                || seal == null
                || seal.consumed()
                || !seal.completion().isDone()
                || !sealMatchesRoute(seal.seal(), command)) {
            return CompletableFuture.completedFuture(null);
        }
        if (targetMeshName == null) targetMeshName = observed.meshName();
        RelocationRouteUpdate update;
        try {
            update =
                    new RelocationRouteUpdate(
                            command.actor().actorId(),
                            command.actor().generation(),
                            targetMeshName,
                            observed.nodeRid(),
                            command.targetNodeRid(),
                            command.targetNodeGeneration(),
                            command.previousAuthorityOwnerGeneration(),
                            command.currentAuthorityOwnerGeneration(),
                            command.session().bindingGeneration());
        } catch (RuntimeException invalid) {
            return CompletableFuture.completedFuture(null);
        }
        if (!observed.matchesSource(update)) {
            return CompletableFuture.completedFuture(null);
        }
        ZLinkBackendActorRef target =
                new ZLinkBackendActorRef(
                        update.targetNodeRid(), update.actorId(), update.objectGeneration());
        ZLinkBoundActor actor = currentBoundActor(update.actorId());
        RouteFlight flight =
                new RouteFlight(
                        command, observed, update, actor, target, new CompletableFuture<>());
        routeFlights.put(key, flight);
        // §8.1: the deadline ends when this exact command 44 wins the owner turn,
        // before native route preparation. A dequeued expiry observes the same armed state.
        seal.cancelDeadline();
        CompletableFuture.runAsync(
                () -> startRoutePreparation(flight),
                ZLinkExecutionSubmission.infrastructureExecutor());
        return flight.completion();
    }

    private CompletionStage<Void> applyRelocationAbortCore(
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        List<HeldIngress> held;
        SessionRelocationKey key = relocationKey(command);
        SealTerminal terminal = sealTerminals.get(sealKey(command));
        IngressGate gate = ingressGates.get(command.actor().actorId());
        if (terminal == null
                || terminal.consumed()
                || !terminal.completion().isDone()
                || !sealMatchesRoute(terminal.seal(), command)
                || gate == null
                || !command.relocation().equals(gate.seal)) {
            return CompletableFuture.completedFuture(null);
        }
        gate.seal = null;
        held = gate.detachHeld();
        terminal.consume(held);
        recordRouteTerminalLocked(command);
        resumeHeld(held);
        return CompletableFuture.completedFuture(null);
    }

    private CompletionStage<Void> protocolRouteConflict(String message) {
        return CompletableFuture.failedFuture(
                new ZLinkConfigurationException(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, message));
    }

    private void startRoutePreparation(RouteFlight flight) {
        CompletionStage<Void> preparation;
        try {
            preparation =
                    flight.actor()
                            .prepareNativeActorRoute(
                                    flight.update().targetMeshName(),
                                    flight.targetActor(),
                                    flight.command().targetNodeGeneration(),
                                    flight.command().currentAuthorityOwnerGeneration(),
                                    flight.command().targetOwnerLeaseGeneration(),
                                    RELAY_SUBMIT_TIMEOUT);
        } catch (RuntimeException failure) {
            preparation = CompletableFuture.failedFuture(failure);
        }
        preparation.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        failRouteFlight(flight, unwrapRouteFailure(failure));
                    } else {
                        commitPreparedRouteFlight(flight);
                    }
                });
    }

    private void commitPreparedRouteFlight(RouteFlight flight) {
        RouteCommitState state;
        try {
            state =
                    inStateLane(
                            () -> {
                                List<HeldIngress> held = null;
                                Throwable failure = null;
                                SessionRelocationKey key = relocationKey(flight.command());
                                StoredBindingRoute current =
                                        bindingRoutes.get(flight.command().actor().actorId());
                                SealTerminal seal = sealTerminals.get(sealKey(flight.command()));
                                IngressGate gate =
                                        ingressGates.get(flight.command().actor().actorId());
                                ZLinkBoundActor liveActor =
                                        bound.stream()
                                                .filter(
                                                        candidate ->
                                                                candidate
                                                                        .actorId()
                                                                        .equals(
                                                                                flight.command()
                                                                                        .actor()
                                                                                        .actorId()))
                                                .map(ZLinkBoundActor.class::cast)
                                                .findFirst()
                                                .orElse(null);
                                if (routeFlights.get(key) != flight
                                        || relocationStopped
                                        || current != flight.sourceRoute()
                                        || !current.matchesSource(flight.update())
                                        || liveActor != flight.actor()
                                        || seal == null
                                        || seal.consumed()
                                        || !seal.completion().isDone()
                                        || !sealMatchesRoute(seal.seal(), flight.command())
                                        || gate == null
                                        || !flight.command().relocation().equals(gate.seal)) {
                                    failure =
                                            new ZLinkConfigurationException(
                                                    "Session route or authority changed during"
                                                            + " native preparation: "
                                                            + flight.command().actor().actorId());
                                } else {
                                    flight.actor()
                                            .commitPreparedNativeActorRoute(
                                                    flight.targetActor(),
                                                    flight.update().targetMeshName());
                                    // Relocation changes the ingress destination only. The indexed
                                    // outbound generation, physical Session and actor slot stay
                                    // current.
                                    bindingRoutes.put(
                                            flight.command().actor().actorId(),
                                            current.toTarget(
                                                    flight.update(),
                                                    flight.command().targetOwnerLeaseGeneration()));
                                    gate.seal = null;
                                    held = gate.detachHeld();
                                    seal.consume(held);
                                    recordRouteTerminalLocked(flight.command());
                                    routeFlights.remove(key, flight);
                                }
                                return new RouteCommitState(held, failure);
                            });
        } catch (RuntimeException failure) {
            failRouteFlight(flight, failure);
            return;
        }
        if (state.failure() != null) {
            failRouteFlight(flight, state.failure());
            return;
        }
        resumeHeld(state.held());
        flight.completion()
                .completeAsync(() -> null, ZLinkExecutionSubmission.infrastructureExecutor());
    }

    private record RouteCommitState(List<HeldIngress> held, Throwable failure) {}

    private void failRouteFlight(RouteFlight flight, Throwable failure) {
        closeRelocationSession(failure, null, flight);
    }

    private static Throwable unwrapRouteFailure(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private record RelocationRouteUpdate(
            String actorId,
            long objectGeneration,
            String targetMeshName,
            RoutingId sourceNodeRid,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long sourceAuthorityOwnerGeneration,
            long targetAuthorityOwnerGeneration,
            long bindingGeneration) {
        RelocationRouteUpdate {
            // targetNodeGeneration is a node lifecycle-generation opaque
            // equality token (.NET ulong, spec 01-glossary "Lifecycle
            // generation"): full range, only zero is unassigned. A signed
            // `<= 0` sentinel wrongly rejects a legitimate negative-as-long
            // value. objectGeneration/sourceAuthorityOwnerGeneration/
            // bindingGeneration/targetAuthorityOwnerGeneration are
            // spec-bounded to `1..long.MaxValue`, so `<= 0` is valid presence
            // validation; it does not establish ordering between projections.
            if (actorId == null
                    || actorId.isBlank()
                    || objectGeneration <= 0
                    || targetNodeGeneration == 0
                    || sourceAuthorityOwnerGeneration <= 0
                    || bindingGeneration <= 0
                    || targetAuthorityOwnerGeneration <= 0) {
                throw new IllegalArgumentException(
                        "relocation binding-route generations are invalid");
            }
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            if (targetMeshName == null || targetMeshName.isBlank()) {
                throw new IllegalArgumentException("relocation target Mesh name is required");
            }
        }
    }

    private record StoredBindingRoute(
            String actorId,
            long objectGeneration,
            String meshName,
            RoutingId nodeRid,
            long bindingGeneration,
            long ownerLeaseGeneration) {
        StoredBindingRoute withOwnerLease(long leaseGeneration) {
            return new StoredBindingRoute(
                    actorId,
                    objectGeneration,
                    meshName,
                    nodeRid,
                    bindingGeneration,
                    leaseGeneration);
        }

        boolean matchesSource(RelocationRouteUpdate update) {
            return actorId.equals(update.actorId())
                    && objectGeneration == update.objectGeneration()
                    && nodeRid.equals(update.sourceNodeRid())
                    && bindingGeneration == update.bindingGeneration();
        }

        StoredBindingRoute toTarget(RelocationRouteUpdate update, long targetOwnerLeaseGeneration) {
            return new StoredBindingRoute(
                    actorId,
                    objectGeneration,
                    update.targetMeshName(),
                    update.targetNodeRid(),
                    bindingGeneration,
                    targetOwnerLeaseGeneration);
        }

        StoredBindingRoute toNativeTarget(ZLinkBackendActorRef targetActor) {
            return new StoredBindingRoute(
                    actorId,
                    objectGeneration,
                    meshName,
                    targetActor.nodeRid(),
                    bindingGeneration,
                    ownerLeaseGeneration);
        }
    }

    static final class IngressGate {
        final long objectGeneration;
        final long bindingGeneration;
        private long acceptedHighWater;
        private long activeIngress;
        private ZLinkServiceM6BWireCodec.RelocationIdentity seal;
        private final ArrayDeque<HeldIngress> held = new ArrayDeque<>();

        IngressGate(long objectGeneration, long bindingGeneration) {
            this.objectGeneration = objectGeneration;
            this.bindingGeneration = bindingGeneration;
        }

        private long accept(long sequence) {
            if (sequence <= 0 || sequence <= acceptedHighWater) {
                throw new ZLinkConfigurationException("Session ingress sequence is not monotonic");
            }
            acceptedHighWater = sequence;
            return sequence;
        }

        private List<HeldIngress> detachHeld() {
            if (held.isEmpty()) {
                return List.of();
            }
            List<HeldIngress> pending = new ArrayList<>(held);
            held.clear();
            return pending;
        }
    }

    private record HeldIngress(
            ZLinkBoundActor actor,
            LongFunction<CompletionStage<Void>> operation,
            CompletableFuture<Void> result) {}

    private boolean isCurrentBinding(ZLinkBoundActor actor) {
        return actor != null && bound.contains(actor);
    }
}
