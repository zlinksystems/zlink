package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;

/** Test-only access to package-owned actor runtime state. */
public final class ZLinkActorRuntimeTestAccess {
    private ZLinkActorRuntimeTestAccess() {}

    /** Hold the real snapshot between the registry lookup and the Actor queue claim. */
    @SuppressWarnings("unchecked")
    public static void holdClaim(
            ZLinkActorRuntime runtime,
            CompletableFuture<Void> start,
            CompletableFuture<Void> resume,
            Duration timeout)
            throws Exception {
        var field = ZLinkActorDispatchSerials.class.getDeclaredField("targetResolver");
        field.setAccessible(true);
        var resolver =
                (Function<String, CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot>>)
                        field.get(runtime.dispatches);
        var selected = new CompletableFuture<Void>();
        Function<String, CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot>> gate =
                id ->
                        resolver.apply(id)
                                .thenCompose(
                                        snapshot ->
                                                selected.complete(null)
                                                        ? resume.thenApply(ignored -> snapshot)
                                                        : CompletableFuture.completedFuture(
                                                                snapshot));
        field.set(runtime.dispatches, gate);
        try {
            start.complete(null);
            selected.get(timeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        } finally {
            field.set(runtime.dispatches, resolver);
        }
    }

    /** Keeps the first lookup pending until a real delivery has joined the same arrival line. */
    public static void holdArrival(
            ZLinkActorRuntime runtime,
            String id,
            CompletableFuture<Void> resume,
            CompletableFuture<Void> release,
            Duration timeout)
            throws Exception {
        var context = runtime.actorRegistry.currentContext(id);
        var field = context.getClass().getDeclaredField("arrivals");
        field.setAccessible(true);
        var line = (ZLinkActorArrivalLine) field.get(context);
        var waiting = ZLinkActorArrivalLine.class.getDeclaredField("waiting");
        waiting.setAccessible(true);
        var head = new CompletableFuture<ZLinkActorDispatchTarget.QueuedTurn>();
        line.add(() -> head, ignored -> CompletableFuture.completedFuture(null));
        release.thenRun(() -> head.complete(null));
        resume.complete(null);
        long start = System.nanoTime();
        for (; ; ) {
            synchronized (line) {
                if (((ArrayDeque<?>) waiting.get(line)).size() >= 2) return;
            }
            if (System.nanoTime() - start > timeout.toNanos())
                throw new AssertionError("No Actor arrival");
            Thread.sleep(1);
        }
    }

    /** Observe the creation result before delivery checks the discarded caller's turn. */
    public static CompletionStage<?> createBeforeTurnDelivery(
            ZLinkActorRuntime runtime, String id, Duration timeout) {
        return runtime.submitCreate(id, "player", ZLinkMessage.empty(), false, null, timeout);
    }

    public static void retainMessageFollowSource(
            ZLinkActorRuntime runtime,
            ZLinkActor actor,
            ZLinkBackendActorRef sourceActorRef,
            ZLinkBackendActorRef targetActorRef,
            SpotTransportAddress targetAddress,
            String targetMeshName,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute) {
        runtime.retainMessageFollowSource(
                actor, sourceActorRef, targetActorRef, targetAddress, targetMeshName, targetRoute);
    }

    public static ZLinkServiceMessageFollowWireCodec.ActorRoute messageFollowSourceRoute(
            ZLinkActorRuntime runtime, String actorId) {
        return runtime.handoff.messageFollowSource(actorId).orElseThrow().sourceRoute();
    }

    public static ZLinkServiceM6BWireCodec.ActorRouteFence messageFollowTargetRoute(
            ZLinkActorRuntime runtime, String actorId) {
        return runtime.handoff.messageFollowSource(actorId).orElseThrow().rawTargetRoute();
    }

    public static void removeMessageFollowSource(
            ZLinkActorRuntime runtime, ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute) {
        var source = runtime.handoff.messageFollowSource(sourceRoute).orElseThrow();
        runtime.removeMessageFollowSource(source);
    }

    /** The live execution state of a local Actor, for the text of a failed assertion. */
    public static String describe(ZLinkActorRuntime runtime, String actorId) {
        ZLinkActor actor = runtime.actorRegistry.actor(actorId);
        var context = actor == null ? null : runtime.actorRegistry.context(actor);
        if (context == null) return "absent";
        return "spot="
                + context.joinedSpotId()
                + ", moving="
                + context.moving()
                + ", paused="
                + (context.execution != null && context.execution.paused());
    }

    /**
     * Ends with the running destroy or teardown of a local Actor, or at once when there is none. A
     * destroy returns before that, on its Closing CAS (Actor model §6.8). A failed destroy stays
     * registered and gives its failure.
     */
    public static CompletionStage<Void> awaitTeardown(ZLinkActorRuntime runtime, String actorId) {
        return runtime.dispatches.awaitTeardown(actorId);
    }

    public static ZLinkStateLane dispatchLane(ZLinkActorRuntime runtime) {
        return runtime.dispatches.stateLane;
    }

    /** Runs the operation as this Actor's turn without queueing it. */
    public static CompletionStage<Void> runTurn(
            ZLinkActorRuntime runtime, String actorId, Supplier<CompletionStage<Void>> operation) {
        return runtime.dispatches
                .prepareAsync(actorId)
                .thenCompose(turn -> runtime.dispatches.runTurn(turn, operation));
    }

    public static ZLinkActorJoinRelocationPort actorJoinRelocationPort(ZLinkActorRuntime runtime) {
        return runtime.actorJoinRelocationPort;
    }

    public static ZLinkActor actor(ZLinkActorRuntime runtime, String actorId) {
        return runtime.actorRegistry.actor(actorId);
    }

    public static ZLinkBackendActorRef actorRef(ZLinkActorRuntime runtime, String actorId) {
        ZLinkActor actor = runtime.actorRegistry.actor(actorId);
        return actor == null ? null : runtime.actorRegistry.context(actor).actorRef();
    }

    public static void requireDeferredJoinRegistration(ZLinkActorRuntime runtime, String actorId) {
        ZLinkActor actor = runtime.actorRegistry.actor(actorId);
        runtime.requireDeferredJoinRegistration(runtime.actorRegistry.context(actor));
    }
}
