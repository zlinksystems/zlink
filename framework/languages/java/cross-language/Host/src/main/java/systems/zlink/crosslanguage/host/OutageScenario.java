package systems.zlink.crosslanguage.host;

import systems.zlink.crosslanguage.host.UserSpotJoinContracts.*;
import systems.zlink.framework.actors.ZLinkActorClient;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** File-driven orchestration runs outside application handler turns. */
final class OutageScenario {
    private final HostArgs args;
    private final EventSink sink;
    private final CrossLanguageOutageStore store;
    private final ZLinkActorManager actors;
    private final ZLinkActorClient client;
    private final ZLinkFrameworkRuntime runtime;
    private final String actorId;
    private final String runId;
    private final boolean target;
    private final RelocationActorAdapter.RestoreGate restoreGate;
    private CrossLanguageOutageStore.Authority original;
    private RelocationActor instance;
    private int creations;
    private int expiredInstanceProbeExecutions;
    private boolean expiredInstanceObserved;
    private RelocationActor expiredInstance;
    private long newLease;
    private CompletionStage<UserSpotJoinRes> join;

    OutageScenario(
            HostArgs args,
            EventSink sink,
            CrossLanguageOutageStore store,
            ZLinkActorManager actors,
            ZLinkActorClient client,
            ZLinkFrameworkRuntime runtime) {
        this.args = args;
        this.sink = sink;
        this.store = store;
        this.actors = actors;
        this.client = client;
        this.runtime = runtime;
        actorId = args.option("actor-id", "cross-lang-user-spot-actor");
        runId = args.require("outage-run-id");
        target = "user-spot-target".equals(args.mode());
        restoreGate = target ? RelocationActorAdapter.holdRestore(actorId) : null;
    }

    void run() {
        long sequence = 0;
        Path commandFile = Path.of(args.require("outage-control-prefix") + ".command");
        try {
            while (true) {
                long previous = sequence;
                String[] command = waitCommand(commandFile, previous);
                sequence = Long.parseLong(command[1]);
                execute(command[2]);
                sink.append(
                        "outage-ack|run=" + runId + "|seq=" + sequence + "|phase=" + command[2]);
                if ("completed".equals(command[2])) return;
            }
        } catch (Exception failure) {
            Throwable cause = failure;
            while ((cause instanceof ExecutionException
                            || cause instanceof java.util.concurrent.CompletionException)
                    && cause.getCause() != null) cause = cause.getCause();
            sink.append("outage-error|run=" + runId + "|seq=" + sequence + "|error=" + cause);
        } finally {
            if (restoreGate != null) restoreGate.release();
        }
    }

    private String[] waitCommand(Path file, long previous) throws Exception {
        while (true) {
            if (Files.exists(file)) {
                String[] fields = Files.readString(file).strip().split("\t", -1);
                if (fields.length == 3 && runId.equals(fields[0])) {
                    long sequence = Long.parseLong(fields[1]);
                    if (sequence == previous + 1) return fields;
                    require(sequence <= previous, "command sequence skipped");
                }
            }
            Thread.sleep(10);
        }
    }

    private void execute(String command) throws Exception {
        switch (command) {
            case "steady" -> {
                original = authority();
                require(original.steadyReady(), "actor authority is not steady Ready");
                if (!target) {
                    probe("steady");
                    instance = RelocationActor.observed(actorId);
                    require(instance != null, "source instance missing");
                    creations = RelocationActor.creations(actorId);
                    sink.append(
                            "outage-identity|instance="
                                    + instance.instanceId()
                                    + "|creations="
                                    + creations
                                    + "|objectGeneration="
                                    + original.objectGeneration()
                                    + "|authorityOwnerGeneration="
                                    + original.authorityOwnerGeneration()
                                    + "|lease="
                                    + original.ownerLeaseGeneration());
                }
            }
            case "outage" -> {
                require(!target, "outage belongs to source");
                store.outage();
                await(store.failedOperation());
            }
            case "renew" -> {
                newLease = original.ownerLeaseGeneration();
                var previous = await(runtime.monitoringLocationRuntimeQuery().getStatus())
                        .ownerLeaseRenewedAt();
                store.recover(false);
                waitUntil(
                        () -> {
                            try {
                                var status = await(runtime.monitoringLocationRuntimeQuery().getStatus());
                                return status.ownerLeaseHealthy()
                                        && status.ownerLeaseRenewedAt() != null
                                        && !status.ownerLeaseRenewedAt().equals(previous);
                            } catch (Exception failure) {
                                throw new IllegalStateException(failure);
                            }
                        },
                        "same-token renewal not observed");
            }
            case "expired" -> {
                require(original != null, "steady observation missing");
                waitUntil(
                        () -> {
                            try {
                                return await(store.readOwnerLease(original.ownerId())) == null;
                            } catch (Exception failure) {
                                throw new IllegalStateException(failure);
                            }
                        },
                        "original owner lease did not expire in the Location Store");
                expiredInstanceProbeExecutions = instance.probeExecutions();
                expiredInstance = instance;
                expiredInstanceObserved = true;
            }
            case "recover" -> {
                require(!target, "recovery belongs to source");
                store.recover(true);
                waitUntil(
                        () -> {
                            try {
                                var read = await(store.readOwnerLease(original.ownerId()));
                                if (read != null && read != original.ownerLeaseGeneration()) {
                                    newLease = read;
                                    return true;
                                }
                                return false;
                            } catch (Exception failure) {
                                throw new IllegalStateException(failure);
                            }
                        },
                        "new owner lease was not claimed");
                sink.append(
                        "outage-recovered-lease|old="
                                + original.ownerLeaseGeneration()
                                + "|new="
                                + newLease);
            }
            case "release-descriptor" -> await(store.releaseDescriptor());
            case "partial" -> {
                await(store.descriptorPending());
                int before = instance.probeExecutions();
                try {
                    probe("partial");
                    throw new IllegalStateException("operation ran before descriptor confirmation");
                } catch (ExecutionException failure) {
                    Throwable cause = failure.getCause();
                    while (cause instanceof java.util.concurrent.CompletionException)
                        cause = cause.getCause();
                    require(
                            cause instanceof ZLinkFrameworkException framework
                                    && framework.kind() == ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                            "partial confirmation operation did not fail with ShuttingDown: "
                                    + cause);
                }
                require(
                        before == instance.probeExecutions(),
                        "partial confirmation executed a handler");
                sink.append("outage-partial|kind=ShuttingDown|handlerExecutions=0");
            }
            case "resumed" -> {
                boolean expired = newLease != original.ownerLeaseGeneration();
                waitUntil(
                        () -> {
                            try {
                                return await(runtime.monitoringLocationRuntimeQuery().getStatus())
                                        .ownerLeaseHealthy();
                            } catch (Exception failure) {
                                throw new IllegalStateException(failure);
                            }
                        },
                        "owner lease did not recover");
                if (expired) {
                    waitUntil(
                            () -> {
                                try {
                                    return await(store.authorityMissing());
                                } catch (Exception failure) {
                                    throw new IllegalStateException(failure);
                                }
                            },
                            "discarded authority remained");
                    require(store.descriptorLease() == newLease, "descriptor lease mismatch");
                    require(
                            Program.createJoinActor(actors, args.require("mesh-name"), actorId)
                                    instanceof ZLinkActorCreateResult.Created,
                            "expected a new actor after expiry");
                }
                int oldCalls = instance.probeExecutions();
                probe("resumed");
                require(
                        instance.probeExecutions() == oldCalls + (expired ? 0 : 1),
                        "unexpected dispatch to the original actor");
                require(
                        (instance != RelocationActor.observed(actorId)) == expired,
                        "unexpected actor instance after recovery");
                require(
                        RelocationActor.creations(actorId) == creations + (expired ? 1 : 0),
                        "unexpected actor creation count");
                var recovered = authority();
                require(
                        expired
                                ? original.objectGeneration() != recovered.objectGeneration()
                                : original.sameIncarnation(recovered),
                        "unexpected actor generation");
                require(
                        recovered.ownerId().equals(original.ownerId())
                                && recovered.ownerLeaseGeneration() == newLease,
                        "actor lease mismatch");
                original = recovered;
                instance = RelocationActor.observed(actorId);
                creations = RelocationActor.creations(actorId);
                sink.append(
                        "outage-resumed|instance="
                                + instance.instanceId()
                                + "|creations="
                                + creations);
            }
            case "relocation" ->
                    join =
                            client.requestToActor(
                                            actorId,
                                            new BeginUserSpotJoinReq(
                                                    args.require("spot-id"), "outage-relocation"))
                                    .timeout(Duration.ofSeconds(45))
                                    .submit(UserSpotJoinRes.class);
            case "staged" -> {
                require(restoreGate != null, "staged observation belongs to target");
                await(restoreGate.entered());
                var found = await(actors.find(actorId)).orElseThrow();
                require(
                        found.nodeRid()
                                .equals(
                                        systems.zlink.contracts.core.RoutingId.fromHex(
                                                original.nodeRidHex())),
                        "public Find exposed the target before NewOwner commit");
                RelocationActor staged = RelocationActor.observed(actorId);
                require(
                        staged != null && staged.probeExecutions() == 0,
                        "target handler executed before commit");
                // Hold the public restore callback after applying application state. Public Find
                // and handler counts verify that this earlier boundary is not yet published.
                // The target's private committed fence has no public observation API.
                sink.append(
                        "outage-observation|targetCommittedFence=unavailable|newOwnerCommitBoundary=unavailable|replacement=restore-callback-pending-and-find-source-and-zero-handlers");
                sink.append(
                        "outage-staged|find=source|handlerExecutions=0|fence=unobserved|boundary=restore-callback-pending");
            }
            case "commit" -> {
                require(restoreGate != null, "restore release belongs to target");
                restoreGate.release();
            }
            case "completed" -> {
                if (join != null) require(await(join).accepted(), "public Join was rejected");
                String firstMarker = target ? "target-committed" : "outage-source-response";
                String nextMarker = target ? "target-follow-up" : "outage-source-followup";
                RelocationActor targetInstance = RelocationActor.observed(actorId);
                int firstBefore = targetInstance == null ? 0 : targetInstance.probeExecutions(firstMarker);
                UserSpotProbeRes first = probe(firstMarker);
                targetInstance = RelocationActor.observed(actorId);
                if (target) require(targetInstance.probeExecutions(firstMarker) == firstBefore + 1,
                        "committed probe did not execute exactly once");
                int nextBefore = targetInstance == null ? 0 : targetInstance.probeExecutions(nextMarker);
                UserSpotProbeRes next = probe(nextMarker);
                targetInstance = RelocationActor.observed(actorId);
                if (target) require(targetInstance.probeExecutions(nextMarker) == nextBefore + 1,
                        "follow-up probe did not execute exactly once");
                if (target) {
                    RelocationActor observedTarget = targetInstance;
                    waitUntil(() -> observedTarget.probeExecutions("outage-source-response") == 1
                                    && observedTarget.probeExecutions("outage-source-followup") == 1,
                            "source post-commit probes were not observed");
                    require(targetInstance.probeExecutions(firstMarker) == 1
                                    && targetInstance.probeExecutions(nextMarker) == 1,
                            "target post-commit probe marker did not execute exactly once");
                }
                if (target) {
                    var found = await(actors.find(actorId)).orElseThrow();
                    require(
                            found.nodeRid().toString().equals(first.nodeRid()),
                            "public Find did not expose the responding target after NewOwner"
                                    + " commit");
                }
                require(
                        !first.nodeRid()
                                .equals(
                                        systems.zlink.contracts.core.RoutingId.fromHex(
                                                        original.nodeRidHex())
                                                .toString()),
                        "post-commit reply came from source");
                require(first.nodeRid().equals(next.nodeRid()), "follow-up reply changed owner");
                if (!target && expiredInstanceObserved) {
                    require(expiredInstance.probeExecutions() == expiredInstanceProbeExecutions,
                            "discarded actor executed after lease expiry");
                }
                // Recovered source/coordinator fence is observed only on .NET; the other sources
                // record Preparing/Captured in authority after
                // https://github.com/zlink-systems/zlink/issues/4718.
                sink.append("outage-completed|nodeRid=" + next.nodeRid());
            }
            default -> throw new IllegalArgumentException("unknown outage command " + command);
        }
    }

    private CrossLanguageOutageStore.Authority authority() throws Exception {
        return await(store.readAuthority());
    }

    private UserSpotProbeRes probe(String marker) throws Exception {
        return await(
                client.requestToActor(actorId, new UserSpotProbeReq(marker))
                        .timeout(Duration.ofSeconds(5))
                        .submit(UserSpotProbeRes.class));
    }

    private <T> T await(CompletionStage<T> stage) throws Exception {
        var future = stage.toCompletableFuture();
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (true) {
            try {
                return future.get(10, TimeUnit.MILLISECONDS);
            } catch (java.util.concurrent.TimeoutException pending) {
                require(System.nanoTime() < deadline, "outage observation timed out");
            }
        }
    }

    private void waitUntil(BooleanSupplier observed, String failure) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!observed.getAsBoolean()) {
            if (System.nanoTime() >= deadline) throw new IllegalStateException(failure);
            Thread.sleep(10);
        }
    }

    private static void require(boolean condition, String failure) {
        if (!condition) throw new IllegalStateException(failure);
    }
}
