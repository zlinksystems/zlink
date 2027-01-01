using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests;

public sealed class RuntimeConformanceFixtureTests
{
    [ThreadStatic]
    private static bool _insideAdmissionCall;

    [Fact]
    public void Serial_execution_arbitration_limits_match_the_shared_fixture()
    {
        using var document = Load("serial-execution-v1.json");
        var limits = document.RootElement.GetProperty("limits");

        Assert.Equal(
            ZLinkExecutionLanePolicy.Default.OwnerTimeBudget.TotalMilliseconds,
            limits.GetProperty("ownerTimeBudgetMilliseconds").GetInt32()
        );
        Assert.Equal(
            ZLinkExecutionLanePolicy.Default.LifecycleBurstLimit,
            limits.GetProperty("lifecycleBurstLimit").GetInt32()
        );
        Assert.Equal(8, ZLinkExecutionLanePolicy.Default.LifecycleBurstLimit);
        Assert.Equal(
            TimeSpan.FromMilliseconds(10),
            ZLinkExecutionLanePolicy.Default.OwnerTimeBudget
        );
    }

    [Fact]
    public void Serial_work_fifo_preserves_order_and_detaches_items_for_reappend()
    {
        var first = new ZLinkSerialWorkItem(static _ => ValueTask.CompletedTask);
        var second = new ZLinkSerialWorkItem(static _ => ValueTask.CompletedTask);
        var third = new ZLinkSerialWorkItem(static _ => ValueTask.CompletedTask);
        var source = new ZLinkSerialWorkQueue();
        var target = new ZLinkSerialWorkQueue();

        source.Enqueue(first);
        source.Enqueue(second);
        source.Enqueue(third);

        Assert.Equal(3, source.Count);
        Assert.Equal([first, second, third], source.ToArray());
        Assert.Throws<InvalidOperationException>(() => target.Enqueue(second));

        Assert.True(source.TryDequeue(out var dequeued));
        Assert.Same(first, dequeued);
        Assert.Null(first.Next);
        target.Enqueue(first);

        source.Clear();
        Assert.Equal(0, source.Count);
        Assert.Null(second.Next);
        Assert.Null(third.Next);
        target.Enqueue(second);
        target.Enqueue(third);

        Assert.Equal([first, second, third], target.ToArray());
        target.Clear();
        Assert.Null(first.Next);
        Assert.Null(second.Next);
        Assert.Null(third.Next);

        source.Enqueue(third);
        Assert.True(source.TryDequeue(out var reappended));
        Assert.Same(third, reappended);
        Assert.False(source.TryDequeue(out _));
    }

    [Fact]
    public void Serial_work_fifo_append_allocates_no_storage()
    {
        var warmup = new ZLinkSerialWorkQueue();
        var warmupItem = new ZLinkSerialWorkItem(static _ => ValueTask.CompletedTask);
        warmup.Enqueue(warmupItem);
        Assert.True(warmup.TryDequeue(out _));

        // Each call appends to its own fresh queue; every window gets fresh queues.
        const int calls = 256;
        var queues = new ZLinkSerialWorkQueue[calls];
        var items = new ZLinkSerialWorkItem[calls][];
        var allocated = PerCallAllocation.MinWindow(
            index =>
            {
                queues[index].Enqueue(items[index][0]);
                queues[index].Enqueue(items[index][1]);
                queues[index].Enqueue(items[index][2]);
            },
            calls,
            beforeWindow: _ =>
            {
                for (var index = 0; index < calls; index++)
                {
                    queues[index] = new ZLinkSerialWorkQueue();
                    items[index] =
                    [
                        new ZLinkSerialWorkItem(static _ => ValueTask.CompletedTask),
                        new ZLinkSerialWorkItem(static _ => ValueTask.CompletedTask),
                        new ZLinkSerialWorkItem(static _ => ValueTask.CompletedTask),
                    ];
                }
            }
        );

        Assert.Equal(0L, allocated);
    }

    [Fact]
    public async Task Serial_lanes_accept_work_beyond_the_former_capacity_boundaries()
    {
        using var document = Load("serial-execution-v1.json");
        var scenarios = document.RootElement.GetProperty("accountingScenarios");
        var applicationCount = Scenario(scenarios, "application-count-boundary")
            .GetProperty("acceptedWorkCount")
            .GetInt32();
        var lifecycleCount = Scenario(scenarios, "lifecycle-count-boundary")
            .GetProperty("acceptedWorkCount")
            .GetInt32();
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var queue = CreateQueue(errorSink);
        var firstStarted = Signal();
        var releaseFirst = Signal();

        try
        {
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostApplicationWithAdmission(
                    async _ =>
                    {
                        firstStarted.TrySetResult();
                        await releaseFirst.Task.ConfigureAwait(false);
                    },
                    out _
                )
            );
            await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            for (var index = 1; index < applicationCount; index++)
                Assert.Equal(
                    ZLinkSerialPostAdmission.Accepted,
                    queue.TryPostApplicationWithAdmission(
                        static _ => ValueTask.CompletedTask,
                        out _
                    )
                );
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostApplicationWithAdmission(
                    static _ => ValueTask.CompletedTask,
                    out var extraApplication
                )
            );
            Assert.Equal(applicationCount + 1, queue.ApplicationPendingCount);

            ZLinkSerialWorkItem? lastLifecycle = null;
            for (var index = 0; index < lifecycleCount; index++)
            {
                Assert.Equal(
                    ZLinkSerialPostAdmission.Accepted,
                    queue.TryPostNextWithAdmission(
                        static _ => ValueTask.CompletedTask,
                        out var accepted
                    )
                );
                lastLifecycle = accepted;
            }
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostNextWithAdmission(
                    static _ => ValueTask.CompletedTask,
                    out var extraLifecycle
                )
            );
            Assert.Equal(lifecycleCount + 1, queue.LifecyclePendingCount);

            releaseFirst.TrySetResult();
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.WhenAll(
                    lastLifecycle!.Completion,
                    extraApplication.Completion,
                    extraLifecycle.Completion
                )
                .WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            releaseFirst.TrySetResult();
        }
    }

    [Fact]
    public async Task Serial_lanes_accept_queued_work_while_both_lanes_are_busy()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var queue = CreateQueue(errorSink);
        var releaseApplication = Signal();
        var releaseLifecycle = Signal();
        try
        {
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostApplicationWithAdmission(
                    async _ => await releaseApplication.Task.ConfigureAwait(false),
                    transferred: false,
                    out var application
                )
            );
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostApplicationWithAdmission(
                    static _ => ValueTask.CompletedTask,
                    transferred: false,
                    out var queuedApplication
                )
            );

            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostNextWithAdmission(
                    async _ => await releaseLifecycle.Task.ConfigureAwait(false),
                    transferred: false,
                    out var lifecycle
                )
            );
            Assert.Equal(
                ZLinkSerialPostAdmission.Accepted,
                queue.TryPostNextWithAdmission(
                    static _ => ValueTask.CompletedTask,
                    transferred: false,
                    out var queuedLifecycle
                )
            );

            releaseApplication.TrySetResult();
            releaseLifecycle.TrySetResult();
            await Task.WhenAll(
                    application.Completion,
                    lifecycle.Completion,
                    queuedApplication.Completion,
                    queuedLifecycle.Completion
                )
                .WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            // A failed assertion must not strand DisposeAsync behind either
            // intentionally blocked callback and mask the actual failure.
            releaseApplication.TrySetResult();
            releaseLifecycle.TrySetResult();
        }
    }

    [Fact]
    public async Task Accepted_work_preserves_sequence_and_post_release_progress()
    {
        using var document = Load("serial-execution-v1.json");
        Assert.True(
            document
                .RootElement.GetProperty("admissionInvariants")
                .GetProperty("enqueueFailureRestoresReservation")
                .GetBoolean()
        );
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errorSink, CancellationToken.None),
            errorSink,
            CancellationToken.None
        );
        var release = Signal();
        var releaseSecond = Signal();
        try
        {
            Assert.Equal(
                ZLinkAcceptedWorkAdmission.Accepted,
                queue.TryPostAccepted(
                    new byte[5],
                    async _ => await release.Task.ConfigureAwait(false),
                    static () => { },
                    out var first
                )
            );
            Assert.Equal(1UL, first.AcceptedSequence);
            Assert.Equal(1, queue.ApplicationPendingCount);
            Assert.Equal(
                ZLinkAcceptedWorkAdmission.Accepted,
                queue.TryPostAccepted(
                    new byte[13],
                    static _ => ValueTask.CompletedTask,
                    static () => { },
                    out _
                )
            );
            Assert.Equal(2, queue.ApplicationPendingCount);

            release.TrySetResult();
            await first.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, queue.ApplicationPendingCount);
            Assert.Equal(
                ZLinkAcceptedWorkAdmission.Accepted,
                queue.TryPostAccepted(
                    new byte[7],
                    async _ => await releaseSecond.Task.ConfigureAwait(false),
                    static () => { },
                    out var second
                )
            );
            Assert.Equal(3UL, second.AcceptedSequence);
            Assert.Equal(1, queue.ApplicationPendingCount);
            releaseSecond.TrySetResult();
            await second.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            release.TrySetResult();
            releaseSecond.TrySetResult();
        }
    }

    [Fact]
    public async Task Lifecycle_debt_selection_matches_the_shared_fixture()
    {
        using var document = Load("serial-execution-v1.json");
        var scenario = document.RootElement.GetProperty("arbitrationScenarios")[0];
        var expected = scenario
            .GetProperty("expectedSelection")
            .EnumerateArray()
            .Select(static item => item.GetString()!)
            .ToArray();
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var queue = CreateQueue(errorSink);
        var blockerStarted = Signal();
        var releaseBlocker = Signal();
        var selected = new ConcurrentQueue<string>();

        Assert.True(
            queue.TryPost(
                async _ =>
                {
                    blockerStarted.TrySetResult();
                    await releaseBlocker.Task.ConfigureAwait(false);
                },
                out _
            )
        );
        await blockerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var completions = new List<Task>();
        foreach (
            var name in scenario
                .GetProperty("lifecycleInput")
                .EnumerateArray()
                .Select(static item => item.GetString()!)
        )
        {
            Assert.True(
                queue.TryPostNext(
                    _ =>
                    {
                        selected.Enqueue(name);
                        return ValueTask.CompletedTask;
                    },
                    out var item
                )
            );
            completions.Add(item.Completion);
        }
        foreach (
            var name in scenario
                .GetProperty("applicationInput")
                .EnumerateArray()
                .Select(static item => item.GetString()!)
        )
        {
            Assert.True(
                queue.TryPostApplication(
                    _ =>
                    {
                        selected.Enqueue(name);
                        return ValueTask.CompletedTask;
                    },
                    out var item
                )
            );
            completions.Add(item.Completion);
        }

        releaseBlocker.TrySetResult();
        await Task.WhenAll(completions).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(expected, selected.ToArray());
    }

    [Fact]
    public async Task Rejected_task_runner_uses_shared_dispatch_without_inline_execution()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        var runner = new ZLinkRuntimeTaskRunner(errorSink, CancellationToken.None);
        await runner.StopAsync();
        await using var queue = new ZLinkSerialExecutionQueue(
            runner,
            errorSink,
            CancellationToken.None
        );
        var completed = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        _insideAdmissionCall = true;
        Assert.True(
            queue.TryPost(
                _ =>
                {
                    completed.TrySetResult(_insideAdmissionCall);
                    return ValueTask.CompletedTask;
                },
                out _
            )
        );
        _insideAdmissionCall = false;

        Assert.False(await completed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public void Same_owner_call_results_match_the_shared_fixture()
    {
        using var document = Load("serial-execution-v1.json");
        using var scope = ZLinkApplicationExecutionContext.Push(
            new ZLinkApplicationExecutionScope(
                "spot-A",
                ZLinkUserSpotExecutionMode.SpotWide,
                "actor-A",
                YieldAllowed: true,
                IsMemberActor: static candidate => candidate == "actor-B"
            )
        );

        foreach (
            var scenario in document.RootElement.GetProperty("sameOwnerCalls").EnumerateArray()
        )
        {
            var target = scenario.GetProperty("target").GetString()!;
            Assert.Equal(
                scenario.GetProperty("async").GetString(),
                ObserveNestedResult(target, ZLinkNestedRequestTerminator.Async)
            );
            Assert.Equal(
                scenario.GetProperty("yield").GetString(),
                ObserveNestedResult(target, ZLinkNestedRequestTerminator.Yield)
            );
        }
    }

    [Fact]
    public async Task Runtime_observation_retention_and_loss_match_the_shared_fixture()
    {
        using var document = Load("runtime-observation-v1.json");
        var root = document.RootElement;
        var limits = root.GetProperty("limits");
        Assert.Equal(
            ZLinkObservationQueue<FixtureStatus>.DefaultTerminalCapacity,
            limits.GetProperty("defaultTerminalCapacity").GetInt32()
        );
        Assert.Equal(
            ulong.Parse(limits.GetProperty("signedLossCounterMaximum").GetString()!),
            ZLinkObservationQueue<FixtureStatus>.IncrementLossCounter(ulong.MaxValue)
        );

        var scenario = root.GetProperty("scenarios")[0];
        var queue = new ZLinkObservationQueue<FixtureStatus>(
            static status => status.Source,
            scenario.GetProperty("terminalCapacity").GetInt32()
        );
        foreach (var operation in scenario.GetProperty("operations").EnumerateArray())
        {
            queue.Publish(
                new FixtureStatus(
                    operation.GetProperty("source").GetString()!,
                    operation.GetProperty("sequence").GetUInt64(),
                    operation.GetProperty("value").GetString()!
                ),
                operation.GetProperty("kind").GetString() == "terminal"
            );
        }
        queue.Complete();

        var observed = new List<ZLinkObservedStatus<FixtureStatus>>();
        await foreach (var status in queue.ReadAllAsync())
            observed.Add(status);

        var expectedIntermediate = scenario
            .GetProperty("expectedRetainedIntermediateBySource")
            .EnumerateObject()
            .ToDictionary(
                static item => item.Name,
                static item => item.Value.GetProperty("value").GetString()!,
                StringComparer.Ordinal
            );
        var expectedTerminal = scenario
            .GetProperty("expectedTerminalFifo")
            .EnumerateArray()
            .Select(static item => item.GetProperty("value").GetString()!)
            .ToArray();
        Assert.Equal(
            expectedIntermediate,
            observed
                .Where(item => expectedIntermediate.ContainsKey(item.Status.Source))
                .ToDictionary(
                    static item => item.Status.Source,
                    static item => item.Status.Value,
                    StringComparer.Ordinal
                )
        );
        Assert.Equal(
            expectedTerminal,
            observed
                .Where(item => !expectedIntermediate.ContainsKey(item.Status.Source))
                .Select(static item => item.Status.Value)
                .ToArray()
        );
        Assert.Equal(
            scenario
                .GetProperty("expectedRetainedSourceKeys")
                .EnumerateArray()
                .Select(static item => item.GetString()!)
                .Order(StringComparer.Ordinal),
            observed
                .Select(static item => item.Status.Source)
                .Distinct(StringComparer.Ordinal)
                .Order(StringComparer.Ordinal)
        );
        foreach (
            var removed in scenario
                .GetProperty("expectedRemovedSourceKeys")
                .EnumerateArray()
                .Select(static item => item.GetString()!)
        )
            Assert.DoesNotContain(observed, item => item.Status.Source == removed);

        var expectedLoss = scenario.GetProperty("expectedLoss");
        Assert.All(
            observed,
            item =>
            {
                Assert.Equal(
                    ulong.Parse(
                        expectedLoss.GetProperty("coalescedIntermediateCount").GetString()!
                    ),
                    item.Loss.CoalescedCount
                );
                Assert.Equal(
                    ulong.Parse(expectedLoss.GetProperty("discardedTerminalCount").GetString()!),
                    item.Loss.DiscardedTerminalCount
                );
            }
        );
    }

    [Fact]
    public void Runtime_observation_loss_counters_saturate_independently()
    {
        using var document = Load("runtime-observation-v1.json");
        var scenario = document.RootElement.GetProperty("scenarios")[1];
        var initial = scenario.GetProperty("initialLoss");
        var increments = scenario.GetProperty("increments");
        var expected = scenario.GetProperty("expectedLoss");
        var coalesced = ulong.Parse(initial.GetProperty("coalescedIntermediateCount").GetString()!);
        var discarded = ulong.Parse(initial.GetProperty("discardedTerminalCount").GetString()!);

        for (
            var index = 0;
            index < increments.GetProperty("coalescedIntermediateCount").GetInt32();
            index++
        )
            coalesced = ZLinkObservationQueue<FixtureStatus>.IncrementLossCounter(coalesced);
        for (
            var index = 0;
            index < increments.GetProperty("discardedTerminalCount").GetInt32();
            index++
        )
            discarded = ZLinkObservationQueue<FixtureStatus>.IncrementLossCounter(discarded);

        Assert.Equal(
            ulong.Parse(expected.GetProperty("coalescedIntermediateCount").GetString()!),
            coalesced
        );
        Assert.Equal(
            ulong.Parse(expected.GetProperty("discardedTerminalCount").GetString()!),
            discarded
        );
    }

    private static string ObserveNestedResult(
        string target,
        ZLinkNestedRequestTerminator terminator
    )
    {
        var failure = Record.Exception(() =>
        {
            if (target == "sameSpot")
                ZLinkApplicationExecutionContext.ValidateSpotRequest("spot-A", terminator);
            else
                ZLinkApplicationExecutionContext.ValidateActorRequest(
                    target switch
                    {
                        "selfActor" => "actor-A",
                        "differentMemberActorOnSameSpot" => "actor-B",
                        _ => "actor-C",
                    },
                    terminator
                );
        });
        if (failure is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.InvalidOperation })
            return "invalidOperation";
        Assert.Null(failure);
        return terminator == ZLinkNestedRequestTerminator.Yield
            ? "resumeOnNewTurn"
            : "awaitWithoutGateRelease";
    }

    private static JsonElement Scenario(JsonElement scenarios, string name) =>
        scenarios.EnumerateArray().Single(item => item.GetProperty("name").GetString() == name);

    private static ZLinkSerialExecutionQueue CreateQueue(ZLinkRuntimeErrorSink errorSink) =>
        new(
            new ZLinkRuntimeTaskRunner(errorSink, CancellationToken.None),
            errorSink,
            CancellationToken.None
        );

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Fact]
    public async Task Route_mesh_placement_counts_follow_the_reporting_mesh_node()
    {
        using var document = Load("route-mesh-placement-v1.json");
        var fixture = document.RootElement;
        Assert.Equal(
            "zlink.framework.route-mesh-placement",
            fixture.GetProperty("fixture").GetString()
        );
        Assert.Equal(1, fixture.GetProperty("version").GetInt32());
        var lease = fixture.GetProperty("ownerLease");
        // Every scenario runs so one report names all divergent scenarios.
        var failures = new List<string>();
        foreach (var scenario in fixture.GetProperty("scenarios").EnumerateArray())
        {
            try
            {
                await RunPlacementScenarioAsync(lease, scenario);
            }
            catch (Exception error)
            {
                failures.Add($"{scenario.GetProperty("name").GetString()}: {error.Message}");
            }
        }
        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    [Fact]
    public async Task Route_mesh_placement_waits_for_Serving_after_a_timed_out_first_lease_claim()
    {
        using var document = Load("route-mesh-placement-v1.json");
        var fixture = document.RootElement;
        var scenario = fixture
            .GetProperty("scenarios")
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == "user-spot-on-first-mesh-node");
        await RunPlacementScenarioAsync(
            fixture.GetProperty("ownerLease"),
            scenario,
            new OwnerClaimTimeoutStore(new ControllableTimeProvider())
        );
    }

    [Fact]
    public async Task Route_mesh_placement_observes_shared_discovery_transitions()
    {
        const string mesh = "discovery";
        const string type = "room";
        using var context = Systems.Zlink.Zlink.CreateContext();
        var node = new ZLinkManagedMeshNode(context, mesh);
        await using var source = new ZLinkBackendSpotNodeWrapper(node);
        var rid = RoutingId.From("placement");
        node.SetRoutingId(rid);
        using var document = Load("route-mesh-placement-v1.json");
        foreach (
            var kind in new[] { ZLinkPlacementObjectKind.Actor, ZLinkPlacementObjectKind.UserSpot }
        )
        foreach (
            var scenario in document
                .RootElement.GetProperty("discoveryTransitions")
                .EnumerateArray()
        )
        {
            var initial = scenario.GetProperty("initial").GetString();
            var update = scenario.GetProperty("update").GetString();
            var result = scenario.GetProperty("result").GetString();
            var provider = new PlacementScanStore();
            var store = new ZLinkProviderLocationRepository(provider);
            var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
            var leaseTracker = new ZLinkOwnerLeaseTracker(store, options);
            var resolver = new ZLinkStoreLocationResolvers(store, leaseTracker, options: options);
            var owner = await store.ClaimLiveOwnerAsync("placement", TimeSpan.FromMinutes(1));
            var descriptor = ZLinkMeshNodeDescriptorFactory.Create(
                new ZLinkFrameworkRegistration(),
                new ZLinkSpotNodeRegistration
                {
                    SpotNodeName = mesh,
                    SpotMeshChannelName = mesh,
                    ObjectRole = ZLinkMeshNodeObjectRole.Server,
                },
                rid,
                lifecycleGeneration: source.LifecycleGeneration,
                endpoint: "tcp://127.0.0.1:1",
                entrySpotId: "entry",
                descriptorRevision: 1,
                ZLinkFrameworkRuntimeState.Preparing
            ) with
            {
                OwnerId = owner.OwnerId,
                LeaseGeneration = owner.LeaseGeneration,
                ObjectCapabilities =
                [
                    new ZLinkObjectCapability(
                        kind,
                        type,
                        ZLinkObjectMaintenancePolicyKind.Disabled,
                        false,
                        0,
                        EntryAccepted: kind == ZLinkPlacementObjectKind.Actor
                    ),
                ],
                PlacementWeight = initial == "zeroWeight" ? 0 : 100,
            };
            if (kind == ZLinkPlacementObjectKind.UserSpot)
                descriptor = descriptor with
                {
                    Capacity = descriptor.Capacity with { SpotTypes = [new(kind, type, 0, 0, 1)] },
                };
            if (initial != "empty")
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    (
                        await store.UpdateMeshNodeAsync(
                            descriptor,
                            ZLinkLocationWriteIntent.NewClaim
                        )
                    ).Status
                );
            await resolver.ListLiveMeshNodesAsync(mesh);
            var discoveryScans = provider.DescriptorScans;
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var selected = resolver
                .SelectPlacementAsync(
                    mesh,
                    kind,
                    initial == "incompatible" ? "other" : type,
                    source,
                    new ZLinkPlacementExclusions(),
                    deadline.Token
                )
                .AsTask();
            if (initial == "preparing")
            {
                Assert.False(selected.IsCompleted);
                Assert.Equal(discoveryScans, provider.DescriptorScans);
                switch (update)
                {
                    case "serving":
                    case "zeroWeight":
                        Assert.Equal(
                            ZLinkLocationWriteStatus.Stored,
                            (
                                await store.UpdateMeshNodeAsync(
                                    descriptor with
                                    {
                                        DescriptorRevision = 2,
                                        State =
                                            update == "serving"
                                                ? ZLinkFrameworkRuntimeState.Serving
                                                : descriptor.State,
                                        PlacementWeight =
                                            update == "zeroWeight" ? 0 : descriptor.PlacementWeight,
                                    },
                                    ZLinkLocationWriteIntent.Renew
                                )
                            ).Status
                        );
                        break;
                    case "empty":
                        await store.RemoveMeshNodeAsync(new(mesh, rid), owner);
                        break;
                    case "expiredLease":
                        await store.ReleaseOwnerLeaseAsync(owner);
                        break;
                }
                if (update is not null)
                {
                    await resolver.ListLiveMeshNodesAsync(mesh);
                    discoveryScans++;
                }
                else
                {
                    deadline.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => selected);
                }
            }
            if (result == "placed")
                Assert.Equal(rid, (await selected)?.Rid);
            if (result == "unavailable")
                Assert.Null(await selected);
            Assert.Equal(
                discoveryScans + scenario.GetProperty("requestScans").GetInt32(),
                provider.DescriptorScans
            );
        }
    }

    private sealed class PlacementScanStore : IZLinkLocationStore
    {
        private readonly ZLinkInMemoryProviderLocationStore _store = new();
        private int _descriptorScans;
        internal int DescriptorScans => Volatile.Read(ref _descriptorScans);

        internal Func<
            Func<ValueTask<ZLinkStoreScanResult>>,
            ValueTask<ZLinkStoreScanResult>
        >? OnDescriptorScan { get; set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => _store.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => _store.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (!request.Prefix.StartsWith("mesh-node\0", StringComparison.Ordinal))
                return _store.ScanAsync(request, cancellationToken);
            Interlocked.Increment(ref _descriptorScans);
            return OnDescriptorScan is { } onScan
                ? onScan(() => _store.ScanAsync(request, cancellationToken))
                : _store.ScanAsync(request, cancellationToken);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Overlapping_discovery_reads_keep_the_one_that_started_last(
        bool laterReadEndsFirst
    )
    {
        await using var discovery = await PlacementDiscovery.CreateAsync();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await discovery.WriteAsync(1, ZLinkFrameworkRuntimeState.Preparing);
        var earlier = await discovery.StartHeldReadAsync();
        await discovery.WriteAsync(2, ZLinkFrameworkRuntimeState.Serving);
        var later = await discovery.StartHeldReadAsync();
        var (first, last) = laterReadEndsFirst ? (later, earlier) : (earlier, later);

        first.Release.SetResult();
        await first.Read;
        var waiting = discovery.SelectAsync(new(), deadline.Token);
        last.Release.SetResult();
        await last.Read;

        Assert.Equal(2UL, (await waiting)?.DescriptorRevision);
        Assert.Equal(2UL, (await discovery.SelectAsync(new(), deadline.Token))?.DescriptorRevision);
        Assert.Equal(2, discovery.Provider.DescriptorScans);
    }

    [Fact]
    public async Task Placement_judges_a_rejected_target_again_only_from_a_new_record()
    {
        await using var discovery = await PlacementDiscovery.CreateAsync();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var excluded = new ZLinkPlacementExclusions();
        await discovery.WriteAsync(1, ZLinkFrameworkRuntimeState.Serving);
        excluded.ExcludeRecord((await discovery.SelectAsync(excluded, deadline.Token))!);
        var scans = discovery.Provider.DescriptorScans;

        Assert.Null(await discovery.SelectAsync(excluded, deadline.Token));
        Assert.Equal(++scans, discovery.Provider.DescriptorScans);

        await discovery.WriteAsync(2, ZLinkFrameworkRuntimeState.Serving);
        var revised = await discovery.SelectAsync(excluded, deadline.Token);
        Assert.Equal(2UL, revised?.DescriptorRevision);
        Assert.Equal(++scans, discovery.Provider.DescriptorScans);

        excluded.ExcludeRecord(revised!);
        await discovery.ReplaceLeaseAsync();
        await discovery.WriteAsync(2, ZLinkFrameworkRuntimeState.Serving);
        var released = await discovery.SelectAsync(excluded, deadline.Token);
        Assert.Equal(2UL, released?.DescriptorRevision);
        Assert.NotEqual(revised!.LeaseGeneration, released!.LeaseGeneration);
        Assert.Equal(++scans, discovery.Provider.DescriptorScans);

        excluded.ExcludeRecord(released);
        await discovery.WriteAsync(3, ZLinkFrameworkRuntimeState.Preparing);
        var waiting = discovery.SelectAsync(excluded, deadline.Token);
        await discovery.WriteAsync(4, ZLinkFrameworkRuntimeState.Serving);
        await discovery.ReadAsync();
        var served = await waiting;
        Assert.Equal(4UL, served?.DescriptorRevision);
        scans += 2;
        Assert.Equal(scans, discovery.Provider.DescriptorScans);

        excluded.ExcludeNode(served!);
        await discovery.WriteAsync(5, ZLinkFrameworkRuntimeState.Serving);
        Assert.Null(await discovery.SelectAsync(excluded, deadline.Token));
        Assert.Equal(++scans, discovery.Provider.DescriptorScans);
    }

    /// <summary>One target node whose records and discovery reads the test controls.</summary>
    private sealed class PlacementDiscovery : IAsyncDisposable
    {
        private const string Mesh = "discovery";
        private const string StableType = "room";
        private static readonly RoutingId Rid = RoutingId.From("placement");
        private readonly Systems.Zlink.IContext _context = Systems.Zlink.Zlink.CreateContext();
        private readonly ZLinkBackendSpotNodeWrapper _source;
        private readonly ZLinkProviderLocationRepository _repository;
        private readonly ZLinkStoreLocationResolvers _resolver;
        private ZLinkLocationOwnerToken _owner;
        private bool _published;

        internal PlacementScanStore Provider { get; } = new();

        private PlacementDiscovery()
        {
            var node = new ZLinkManagedMeshNode(_context, Mesh);
            node.SetRoutingId(Rid);
            _source = new(node);
            _repository = new(Provider);
            var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
            _resolver = new(
                _repository,
                new ZLinkOwnerLeaseTracker(_repository, options),
                options: options
            );
        }

        internal static async Task<PlacementDiscovery> CreateAsync()
        {
            var discovery = new PlacementDiscovery();
            await discovery.ClaimLeaseAsync();
            return discovery;
        }

        private async Task ClaimLeaseAsync() =>
            _owner = await _repository.ClaimLiveOwnerAsync("placement", TimeSpan.FromMinutes(1));

        internal async Task ReplaceLeaseAsync()
        {
            await _repository.RemoveMeshNodeAsync(new(Mesh, Rid), _owner);
            _published = false;
            await _repository.ReleaseOwnerLeaseAsync(_owner);
            await ClaimLeaseAsync();
        }

        internal async Task WriteAsync(ulong revision, ZLinkFrameworkRuntimeState state)
        {
            var descriptor = ZLinkMeshNodeDescriptorFactory.Create(
                new ZLinkFrameworkRegistration(),
                new ZLinkSpotNodeRegistration
                {
                    SpotNodeName = Mesh,
                    SpotMeshChannelName = Mesh,
                    ObjectRole = ZLinkMeshNodeObjectRole.Server,
                },
                Rid,
                lifecycleGeneration: _source.LifecycleGeneration,
                endpoint: "tcp://127.0.0.1:1",
                entrySpotId: "entry",
                descriptorRevision: revision,
                state
            ) with
            {
                OwnerId = _owner.OwnerId,
                LeaseGeneration = _owner.LeaseGeneration,
                ObjectCapabilities =
                [
                    new ZLinkObjectCapability(
                        ZLinkPlacementObjectKind.Actor,
                        StableType,
                        ZLinkObjectMaintenancePolicyKind.Disabled,
                        false,
                        0,
                        EntryAccepted: true
                    ),
                ],
            };
            var written = await _repository.UpdateMeshNodeAsync(
                descriptor,
                _published ? ZLinkLocationWriteIntent.Renew : ZLinkLocationWriteIntent.NewClaim
            );
            Assert.Equal(ZLinkLocationWriteStatus.Stored, written.Status);
            _published = true;
        }

        internal Task ReadAsync() => _resolver.ListLiveMeshNodesAsync(Mesh).AsTask();

        /// <summary>Starts a discovery read and holds the answer that the Store gave.</summary>
        internal async Task<(Task Read, TaskCompletionSource Release)> StartHeldReadAsync()
        {
            var answered = Signal();
            var release = Signal();
            Provider.OnDescriptorScan = async scan =>
            {
                var result = await scan();
                answered.SetResult();
                await release.Task;
                return result;
            };
            var read = ReadAsync();
            await answered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Provider.OnDescriptorScan = null;
            return (read, release);
        }

        internal Task<ZLinkMeshNodeDescriptor?> SelectAsync(
            ZLinkPlacementExclusions excluded,
            CancellationToken cancellationToken
        ) =>
            _resolver
                .SelectPlacementAsync(
                    Mesh,
                    ZLinkPlacementObjectKind.Actor,
                    StableType,
                    _source,
                    excluded,
                    cancellationToken
                )
                .AsTask();

        public async ValueTask DisposeAsync()
        {
            await _source.DisposeAsync();
            _context.Dispose();
        }
    }

    private sealed class OwnerClaimTimeoutStore(ControllableTimeProvider time) : IZLinkLocationStore
    {
        private static readonly string OwnerLeaseKeyPrefix = ZLinkProviderLocationRepository
            .OwnerKey(string.Empty)
            .Value;

        private readonly ZLinkInMemoryProviderLocationStore _store = new(time);
        private readonly TaskCompletionSource<CancellationToken> _firstClaimEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _retryEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _releaseRetry = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal ControllableTimeProvider Time => time;

        internal async Task StartAsync(
            IHostedService hosted,
            IZLinkFrameworkRuntime runtime,
            TimeSpan leaseDeadline
        )
        {
            using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var startup = hosted.StartAsync(watchdog.Token);
            try
            {
                var firstClaim = await _firstClaimEntered.Task.WaitAsync(watchdog.Token);
                Assert.False(firstClaim.IsCancellationRequested);
                Assert.False(_retryEntered.Task.IsCompleted);

                time.Advance(leaseDeadline);
                Assert.True(
                    firstClaim.IsCancellationRequested,
                    "The first owner claim must be canceled at the renew deadline."
                );
                await _retryEntered.Task.WaitAsync(watchdog.Token);
                await startup.WaitAsync(watchdog.Token);

                var status = runtime.Status;
                Assert.Equal(ZLinkFrameworkRuntimeState.Preparing, status.State);
                Assert.False(status.AcceptingWork);
            }
            finally
            {
                if (!startup.IsCompleted)
                    await watchdog.CancelAsync();
                _releaseRetry.TrySetResult();
            }
        }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => _store.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (IsOwnerClaim(request))
            {
                if (!_firstClaimEntered.TrySetResult(cancellationToken))
                    _retryEntered.TrySetResult();
                // The first wait ends at the deadline. The retry waits for the Preparing assertion.
                await _releaseRetry.Task.WaitAsync(cancellationToken);
            }

            return await _store.WriteAsync(request, cancellationToken);
        }

        private static bool IsOwnerClaim(ZLinkStoreWriteRequest request)
        {
            var puts = request.Mutations.OfType<ZLinkStoreMutation.Put>();
            return puts.Any(static put =>
                    put.Key == ZLinkProviderLocationRepository.OwnerCounterKey
                )
                && request
                    .Conditions.OfType<ZLinkStoreCondition.Missing>()
                    .Any(missing =>
                        missing.Key.Value.StartsWith(OwnerLeaseKeyPrefix, StringComparison.Ordinal)
                        && puts.Any(put => put.Key == missing.Key)
                    );
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => _store.ScanAsync(request, cancellationToken);
    }

    [Fact]
    public async Task Route_mesh_placement_uses_create_deadline_and_preserves_ready_objects()
    {
        const string mesh = "discovery";
        const string actorType = "placement-actor";
        const string spotType = "placement-spot";
        await using var provider = BuildPlacementHost(
            new ZLinkInMemoryProviderLocationStore(),
            mesh,
            actorType,
            spotType
        );
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            var repository = provider.GetRequiredService<IZLinkLocationRepository>();
            var resolver = provider.GetRequiredService<ZLinkStoreLocationResolvers>();
            var actorId = $"discovery-actor-{Guid.NewGuid():N}";
            var spotId = $"discovery-spot-{Guid.NewGuid():N}";
            var actor = provider.GetRequiredService<IZLinkActorManager>();
            var spot = provider.GetRequiredService<IZLinkSpotManager>();
            async Task PublishAsync(ZLinkFrameworkRuntimeState state, int weight)
            {
                var local = Assert.Single(await resolver.ListLiveMeshNodesAsync(mesh));
                var written = await repository.UpdateMeshNodeAsync(
                    local with
                    {
                        DescriptorRevision = local.DescriptorRevision + 1,
                        State = state,
                        PlacementWeight = weight,
                    },
                    ZLinkLocationWriteIntent.Renew
                );
                Assert.Equal(ZLinkLocationWriteStatus.Stored, written.Status);
                await resolver.ListLiveMeshNodesAsync(mesh);
            }

            await PublishAsync(ZLinkFrameworkRuntimeState.Preparing, 100);
            var timeout = TimeSpan.FromMilliseconds(500);
            var actorTimeout = Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await actor.GetOrCreate(actorId, actorType).InMesh(mesh).Timeout(timeout).Async()
            );
            var spotTimeout = Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await spot.GetOrCreate(spotId, spotType).InMesh(mesh).Timeout(timeout).Async()
            );
            Assert.All(
                await Task.WhenAll(actorTimeout, spotTimeout),
                error => Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind)
            );
            var newActor = actor.GetOrCreate(actorId, actorType).InMesh(mesh).Async().AsTask();
            var newSpot = spot.GetOrCreate(spotId, spotType).InMesh(mesh).Async().AsTask();
            await PublishAsync(ZLinkFrameworkRuntimeState.Serving, 100);
            Assert.IsType<ZLinkActorCreateResult.Created>(await newActor);
            Assert.Equal(ZLinkSpotCreateState.Created, (await newSpot).State);

            await PublishAsync(ZLinkFrameworkRuntimeState.Preparing, 0);
            Assert.IsType<ZLinkActorCreateResult.Existing>(
                await actor.GetOrCreate(actorId, actorType).InMesh(mesh).Async()
            );
            Assert.Equal(
                ZLinkSpotCreateState.Existing,
                (await spot.GetOrCreate(spotId, spotType).InMesh(mesh).Async()).State
            );
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    private static ServiceProvider BuildPlacementHost(
        IZLinkLocationStore store,
        string mesh,
        string actorType,
        string spotType
    )
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(store);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromSeconds(30);
            var objects = options
                .AddRouteMesh(mesh)
                .Listen($"inproc://placement-discovery-{Guid.NewGuid():N}")
                .Objects()
                .Server();
            PlacementEntrySpotTypes[0](objects);
            PlacementSpotTypes[0](objects, spotType);
            objects.AddActorFactory<PlacementActor, PlacementActorFactory>(
                actorType,
                static factory => factory.DisableRelocation()
            );
        });
        return services.BuildServiceProvider();
    }

    [Theory]
    [InlineData("actor")]
    [InlineData("userSpot")]
    public async Task Creation_selects_a_new_record_after_the_Store_rejects_the_observed_one(
        string kind
    )
    {
        await RunPlacementCreationAsync(
            kind,
            async (store, writeAsync, createAsync) =>
            {
                var fromCreation = new AsyncLocal<bool>();
                var preparingRead = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                ZLinkObjectReserveResult? first = null;
                var reservations = 0;
                store.OnReserve = async reserve =>
                {
                    if (Interlocked.Increment(ref reservations) != 1)
                    {
                        Assert.True(
                            preparingRead.Task.IsCompleted,
                            "The creation reserved again without reading a new record."
                        );
                        return await reserve();
                    }
                    await writeAsync(ZLinkFrameworkRuntimeState.Preparing);
                    return first = await reserve();
                };
                // Only the creation's own read may bring in the new record first.
                store.AfterMeshNodeRead = async (nodes, cancellationToken) =>
                {
                    if (nodes.All(node => node.State != ZLinkFrameworkRuntimeState.Preparing))
                        return;
                    if (fromCreation.Value)
                        preparingRead.TrySetResult();
                    await preparingRead.Task.WaitAsync(cancellationToken);
                };
                try
                {
                    fromCreation.Value = true;
                    var creation = createAsync();
                    fromCreation.Value = false;
                    var ended = await Task.WhenAny(preparingRead.Task, creation)
                        .WaitAsync(TimeSpan.FromSeconds(5));
                    await ended;
                    var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        creation.WaitAsync(TimeSpan.FromSeconds(5))
                    );
                    Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
                    Assert.True(preparingRead.Task.IsCompleted);
                    Assert.Equal(1, reservations);
                }
                finally
                {
                    preparingRead.TrySetResult();
                }
            }
        );
    }

    [Theory]
    [InlineData("actor")]
    [InlineData("userSpot")]
    public async Task Creation_does_not_select_a_target_again_after_the_Store_finds_it_full(
        string kind
    )
    {
        await RunPlacementCreationAsync(
            kind,
            async (store, writeAsync, createAsync) =>
            {
                var reservations = 0;
                store.OnReserve = async _ =>
                {
                    Interlocked.Increment(ref reservations);
                    await writeAsync(ZLinkFrameworkRuntimeState.Serving);
                    return new ZLinkObjectReserveResult.PlacementCapacityExhausted();
                };
                var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(createAsync);
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
                Assert.Equal(1, reservations);
            }
        );
    }

    private static async Task RunPlacementCreationAsync(
        string kind,
        Func<
            LocationRuntimeTests.OutageLeaseStore,
            Func<ZLinkFrameworkRuntimeState, Task>,
            Func<Task>,
            Task
        > scenario
    )
    {
        const string mesh = "discovery";
        const string actorType = "placement-actor";
        const string spotType = "placement-spot";
        await using var provider = BuildPlacementHost(
            new ZLinkInMemoryProviderLocationStore(),
            mesh,
            actorType,
            spotType
        );
        var locations = provider.GetRequiredService<ZLinkFrameworkRegistration>().Locations;
        var store = new LocationRuntimeTests.OutageLeaseStore(locations.ResolveStore()!);
        locations._repository = store;
        Assert.Same(store, provider.GetRequiredService<IZLinkLocationRepository>());
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            await WaitUntilServingAsync(provider);
            var resolver = provider.GetRequiredService<ZLinkStoreLocationResolvers>();
            var descriptor = Assert.Single(await resolver.ListLiveMeshNodesAsync(mesh));
            await WriteAsync(ZLinkFrameworkRuntimeState.Serving);
            await scenario(store, WriteAsync, CreateAsync);

            async Task WriteAsync(ZLinkFrameworkRuntimeState state)
            {
                descriptor = descriptor with
                {
                    DescriptorRevision = descriptor.DescriptorRevision + 1,
                    State = state,
                };
                var written = await store.UpdateMeshNodeAsync(
                    descriptor,
                    ZLinkLocationWriteIntent.Renew
                );
                Assert.Equal(ZLinkLocationWriteStatus.Stored, written.Status);
                if (state == ZLinkFrameworkRuntimeState.Serving)
                    await resolver.ListLiveMeshNodesAsync(mesh);
            }

            Task CreateAsync() =>
                kind == "actor"
                    ? provider
                        .GetRequiredService<IZLinkActorManager>()
                        .Create($"discovery-actor-{Guid.NewGuid():N}", actorType)
                        .InMesh(mesh)
                        .Async()
                        .AsTask()
                    : provider
                        .GetRequiredService<IZLinkSpotManager>()
                        .GetOrCreate($"discovery-spot-{Guid.NewGuid():N}", spotType)
                        .InMesh(mesh)
                        .Async()
                        .AsTask();
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    private static async Task WaitUntilServingAsync(IServiceProvider provider)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await foreach (
            var observed in provider
                .GetRequiredService<IZLinkFrameworkRuntime>()
                .ObserveAsync(timeout.Token)
        )
            if (observed.Status.State == ZLinkFrameworkRuntimeState.Serving)
                return;
        throw new InvalidOperationException("Route mesh placement host stopped before Serving.");
    }

    private static async Task RunPlacementScenarioAsync(
        JsonElement lease,
        JsonElement scenario,
        OwnerClaimTimeoutStore? ownerClaimTimeout = null
    )
    {
        var name = scenario.GetProperty("name").GetString()!;
        var suffix = Guid.NewGuid().ToString("N");
        var nodes = scenario.GetProperty("meshNodes").EnumerateArray().ToArray();
        Assert.True(nodes.Length <= PlacementSpotTypes.Length, name);
        Assert.True(
            nodes.Count(static node => node.GetProperty("instanceSpotFactory").GetBoolean()) <= 1,
            name
        );
        var leaseDeadline = Millis(lease, "renewTimeoutMs");
        // Only the claim timeout scenario advances the clock shared by the host and store.
        var time = ownerClaimTimeout?.Time ?? new ControllableTimeProvider();
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.UseTestTimeProvider(time);
            if (ownerClaimTimeout is null)
                options.AddLocationStore(new ZLinkInMemoryProviderLocationStore(time));
            else
                options.AddLocationStore(ownerClaimTimeout);
            var locations = options.ConfigureLocations();
            locations.PollingInterval = TimeSpan.FromMilliseconds(10);
            locations.OwnerLeaseRenewInterval = Millis(lease, "renewIntervalMs");
            locations.OwnerLeaseRenewTimeout = leaseDeadline;
            // The vector's ttlMs and fencingMarginMs cannot start a host: Location runtime §6.1
            // needs a margin of more than one second. Placement depends on neither.
            for (var index = 0; index < nodes.Length; index++)
            {
                var meshName = nodes[index].GetProperty("meshName").GetString()!;
                Assert.Equal("disabled", nodes[index].GetProperty("spotRelocation").GetString());
                var objects = options
                    .AddRouteMesh(meshName)
                    .Listen($"inproc://placement-{meshName}-{suffix}")
                    .SetActorLimit(nodes[index].GetProperty("actorLimit").GetInt32())
                    .SetSpotLimit(nodes[index].GetProperty("spotLimit").GetInt32())
                    .SetActivationConcurrency(
                        nodes[index].GetProperty("activationConcurrency").GetInt32()
                    )
                    .Objects()
                    .Server();
                PlacementSpotTypes[index](objects, $"placement-spot-{meshName}");
                if (nodes[index].GetProperty("actorFactory").GetBoolean())
                {
                    //  A node creates new Actors only when its Entry Spot type
                    //  accepts the Actor type (Actor model §6.3).
                    PlacementEntrySpotTypes[index](objects);
                    objects.AddActorFactory<PlacementActor, PlacementActorFactory>(
                        "placement-actor",
                        static factory => factory.DisableRelocation()
                    );
                }
                if (nodes[index].GetProperty("instanceSpotFactory").GetBoolean())
                    objects.AddInstanceSpotFactory<PlacementInstanceSpot>(
                        "placement-instance",
                        static factory => factory.DisableRelocation()
                    );
            }
        });
        var provider = services.BuildServiceProvider();
        await using var providerDispose = time.DisposeWithRealTimeAdvance(provider);
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        if (ownerClaimTimeout is null)
            await hosted.StartAsync(CancellationToken.None);
        else
            await ownerClaimTimeout.StartAsync(
                hosted,
                provider.GetRequiredService<IZLinkFrameworkRuntime>(),
                leaseDeadline
            );
        var held = new List<(PlacementHold Hold, Task Operation)>();
        try
        {
            await WaitUntilServingAsync(provider);
            var spots = provider.GetRequiredService<IZLinkSpotManager>();
            var actors = provider.GetRequiredService<IZLinkActorManager>();
            var spotClient = provider.GetRequiredService<IZLinkSpotClient>();
            var actorIndex = 0;
            var instanceIndex = 0;
            string? lastActorId = null;
            string? lastSpotId = null;
            foreach (var entry in scenario.GetProperty("objects").EnumerateArray())
            {
                var meshName = entry.GetProperty("meshName").GetString()!;
                var kind = entry.GetProperty("kind").GetString()!;
                var hold = entry.GetProperty("hold").GetBoolean() ? new PlacementHold(kind) : null;
                for (var count = 0; count < entry.GetProperty("count").GetInt32(); count++)
                {
                    PlacementHold.Current = hold;
                    Task operation;
                    switch (kind)
                    {
                        case "actor":
                            var actorId = $"{name}-actor-{actorIndex++}";
                            lastActorId = actorId;
                            operation = actors
                                .Create(actorId, "placement-actor")
                                .InMesh(meshName)
                                .Timeout(TimeSpan.FromSeconds(10))
                                .Async()
                                .AsTask();
                            break;
                        case "userSpot":
                            operation = CreateUserSpotAsync(
                                spots,
                                meshName,
                                spotId => lastSpotId = spotId
                            );
                            break;
                        case "instanceSpot":
                            operation = spotClient
                                .SendToSpot(
                                    $"{name}-instance-{instanceIndex++}",
                                    new PlacementPing(name)
                                )
                                .InstanceSpot("placement-instance")
                                .InMesh(meshName)
                                .Async()
                                .AsTask();
                            break;
                        case "actorJoin":
                            operation = JoinSpotAsync(
                                PlacementActor.Get(
                                    lastActorId ?? throw new InvalidOperationException(name)
                                ),
                                lastSpotId ?? throw new InvalidOperationException(name)
                            );
                            break;
                        default:
                            throw new InvalidOperationException($"{name}: object kind {kind}");
                    }
                    if (hold is null)
                    {
                        await WithinAsync(operation, $"{name}: {kind}");
                        continue;
                    }
                    held.Add((hold, operation));
                    // A cold send completes at admission while target initialization stays held.
                    if (kind == "instanceSpot")
                        await WithinAsync(operation, $"{name}: admitted {kind}");
                    await WithinAsync(
                        kind == "instanceSpot"
                            ? hold.Entered.Task
                            : Task.WhenAny(hold.Entered.Task, operation),
                        $"{name}: held {kind}"
                    );
                    Assert.True(hold.Entered.Task.IsCompleted, $"{name}: {kind} did not start");
                }
            }
            var runtimeOptions = provider.GetRequiredService<IZLinkRouteMeshRuntimeOptions>();
            foreach (var node in nodes)
                runtimeOptions.Mesh(node.GetProperty("meshName").GetString()!).PlacementWeight =
                    node.GetProperty("placementWeightAfterStartup").GetInt32();
            var runtime = provider.GetRequiredService<IZLinkRouteMeshRuntime>();
            foreach (var expected in scenario.GetProperty("expected").EnumerateArray())
            {
                var meshName = expected.GetProperty("meshName").GetString()!;
                var expectedAvailable = expected.GetProperty("isAvailable").GetBoolean();
                var expectedState =
                    expected.GetProperty("state").GetString() == "degraded"
                        ? ZLinkTopologyState.Degraded
                        : ZLinkTopologyState.Ready;
                using var observationTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await using var observer = runtime
                    .ObserveAsync(meshName, observationTimeout.Token)
                    .GetAsyncEnumerator(observationTimeout.Token);
                Assert.True(
                    await observer.MoveNextAsync(),
                    $"{name}:{meshName}: no status observed"
                );
                var status = observer.Current.Status;
                while (
                    status.Placement.IsAvailable != expectedAvailable
                    || status.State != expectedState
                )
                {
                    Assert.True(
                        await observer.MoveNextAsync(),
                        $"{name}:{meshName}: observation ended"
                    );
                    status = observer.Current.Status;
                }
                var label = $"{name}:{meshName}";
                Assert.True(
                    expected.GetProperty("activeActorCount").GetInt32()
                        == status.Placement.ActiveActorCount,
                    $"{label}:activeActorCount={status.Placement.ActiveActorCount}"
                );
                Assert.True(
                    expected.GetProperty("activeSpotCount").GetInt32()
                        == status.Placement.ActiveSpotCount,
                    $"{label}:activeSpotCount={status.Placement.ActiveSpotCount}"
                );
                Assert.True(
                    expectedAvailable == status.Placement.IsAvailable,
                    $"{label}:isAvailable={status.Placement.IsAvailable}"
                );
                Assert.True(expectedState == status.State, $"{label}:state={status.State}");
            }
        }
        finally
        {
            PlacementHold.Current = null;
            foreach (var (hold, _) in held)
                hold.Release.TrySetResult();
            try
            {
                foreach (var (hold, operation) in held)
                    await WithinAsync(operation, $"{name}: released {hold.Kind}");
            }
            finally
            {
                await time.RunWithRealTimeAdvanceAsync(() =>
                    hosted.StopAsync(CancellationToken.None)
                );
            }
        }
    }

    private static async Task WithinAsync(Task operation, string label)
    {
        try
        {
            await operation.WaitAsync(TimeSpan.FromSeconds(10));
        }
        catch (TimeoutException error)
        {
            throw new TimeoutException($"{label} did not complete.", error);
        }
    }

    private static async Task CreateUserSpotAsync(
        IZLinkSpotManager spots,
        string meshName,
        Action<string> created
    )
    {
        var result = await spots
            .Create($"placement-spot-{meshName}")
            .InMesh(meshName)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        created(result.Spot.SpotId);
    }

    private static async Task JoinSpotAsync(PlacementActor actor, string spotId)
    {
        var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        actor.JoinCompleted = joined;
        // Stands in for the Framework-managed handler turn that owns a deferred Join.
        using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
        {
            actor.Context.JoinSpot(spotId).Timeout(TimeSpan.FromSeconds(10)).Defer();
            handler.Complete();
        }
        await joined.Task;
    }

    private static TimeSpan Millis(JsonElement lease, string field) =>
        TimeSpan.FromMilliseconds(lease.GetProperty(field).GetInt32());

    // Spot factory types are unique per host, so each fixture MeshNode gets its own type.
    private static readonly Action<IZLinkMeshObjectServerBuilder, string>[] PlacementSpotTypes =
    [
        static (objects, stableType) =>
            objects.AddSpotFactory<FirstPlacementSpot>(
                stableType,
                static factory => factory.DisableRelocation()
            ),
        static (objects, stableType) =>
            objects.AddSpotFactory<SecondPlacementSpot>(
                stableType,
                static factory => factory.DisableRelocation()
            ),
    ];

    /// <summary>
    /// Keeps one fixture operation in flight: the matching hook signals <see cref="Entered"/>
    /// and waits for <see cref="Release"/>.
    /// </summary>
    private sealed class PlacementHold(string kind)
    {
        private static PlacementHold? _current;

        internal static PlacementHold? Current
        {
            get => Volatile.Read(ref _current);
            set => Volatile.Write(ref _current, value);
        }

        internal TaskCompletionSource Entered { get; } = Signal();

        internal TaskCompletionSource Release { get; } = Signal();

        internal static async ValueTask WaitAsync(string kind)
        {
            if (Current is not { } hold || hold.Kind != kind)
                return;
            hold.Entered.TrySetResult();
            await hold.Release.Task.ConfigureAwait(false);
        }

        internal string Kind { get; } = kind;
    }

    private abstract class PlacementSpot(IZLinkSpotContext context) : IZLinkSpot<PlacementActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public async ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            await PlacementHold.WaitAsync("userSpot");
            return ZLinkSpotCreateResponse.Accept();
        }

        public async ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            await PlacementHold.WaitAsync("actorJoin");
            return ZLinkSpotActorJoinResult.Accept();
        }

        public ValueTask OnJoinedActorAsync(
            PlacementActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            PlacementActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class FirstPlacementSpot(IZLinkSpotContext context) : PlacementSpot(context);

    private sealed class SecondPlacementSpot(IZLinkSpotContext context) : PlacementSpot(context);

    // Entry Spot types are unique per host, so each Actor-creating fixture
    // MeshNode gets its own type.
    private static readonly Action<IZLinkMeshObjectServerBuilder>[] PlacementEntrySpotTypes =
    [
        static objects => objects.AddEntrySpot<FirstPlacementEntrySpot>(),
        static objects => objects.AddEntrySpot<SecondPlacementEntrySpot>(),
    ];

    private abstract class PlacementEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<PlacementActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnJoinedActorAsync(
            PlacementActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            PlacementActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class FirstPlacementEntrySpot(IZLinkEntrySpotContext context)
        : PlacementEntrySpot(context);

    private sealed class SecondPlacementEntrySpot(IZLinkEntrySpotContext context)
        : PlacementEntrySpot(context);

    private sealed class PlacementInstanceSpot(IZLinkInstanceSpotContext context)
        : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public ValueTask OnInitializeAsync(CancellationToken cancellationToken) =>
            PlacementHold.WaitAsync("instanceSpot");
    }

    private sealed record PlacementPing(string Value);

    private sealed class PlacementActor(IZLinkActorContext context) : IZLinkActor
    {
        private static readonly ConcurrentDictionary<string, PlacementActor> Created = new();

        public IZLinkActorContext Context { get; } = context;

        internal TaskCompletionSource? JoinCompleted { get; set; }

        internal static PlacementActor Get(string actorId) => Created[actorId];

        internal static PlacementActor Register(PlacementActor actor)
        {
            Created[actor.Context.ActorId] = actor;
            return actor;
        }

        public ValueTask OnJoinCompletedAsync(
            ZLinkActorJoinCompletion completion,
            CancellationToken cancellationToken
        )
        {
            if (completion is ZLinkActorJoinCompletion.Accepted)
                JoinCompleted?.TrySetResult();
            else
                JoinCompleted?.TrySetException(
                    new InvalidOperationException($"Actor join completed as {completion}.")
                );
            return ValueTask.CompletedTask;
        }
    }

    private sealed class PlacementActorFactory : IZLinkActorFactory<PlacementActor>
    {
        public async ValueTask<PlacementActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        )
        {
            await PlacementHold.WaitAsync("actor");
            return PlacementActor.Register(new PlacementActor(context));
        }
    }

    private static JsonDocument Load(string name)
    {
        var path = Path.Combine(
            Common.FrameworkTestEnvironment.GetRepoRoot(),
            "framework",
            "runtime",
            "conformance",
            name
        );
        return JsonDocument.Parse(File.ReadAllText(path));
    }

    private sealed record FixtureStatus(string Source, ulong Sequence, string Value);
}
