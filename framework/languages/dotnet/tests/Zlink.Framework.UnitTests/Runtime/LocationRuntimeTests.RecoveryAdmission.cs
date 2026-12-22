using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

public sealed partial class LocationRuntimeTests
{
    [Fact]
    public async Task Recovery_PublishesOpenAdmissionWithClearedOutage()
    {
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        var options = new ZLinkLocationOptions { StoreOutageRetention = true };
        await using var locations = new ZLinkLocationRuntime(options, store, time);
        locations.SubmitRecoveryDescriptorsAsync = _ =>
            ValueTask.FromResult<IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>>(
                new Dictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>()
            );

        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        store.Fail = true;
        Assert.False(await locations.RenewOwnerLeaseOnceAsync());
        Assert.NotNull(locations.GetHealthSnapshot().StoreOutage);

        time.Advance(options.OwnerLeaseTtl + options.OwnerLeaseFencingMargin);
        Assert.False(locations.GetHealthSnapshot().AdmissionOpen);

        // Capture the first reader-visible snapshot after the outage is cleared.
        bool? admissionAtRecovery = null;
        ObserveFirstClearedOutage(
            locations,
            time,
            health => admissionAtRecovery = health.AdmissionOpen
        );
        store.Fail = false;
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());

        Assert.True(admissionAtRecovery);
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task Recovery_BeforeAdmissionDeadline_KeepsInstanceSpotWithOnlyOwnWrites(
        bool ownWriteDuringOutage,
        bool foreignWrite
    )
    {
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        var services = new ServiceCollection();
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            options.OwnerLeaseTtl = TimeSpan.FromDays(7);
            builder
                .AddRouteMesh("recovery-instance")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server()
                .AddInstanceSpotFactory<RecoveryInstanceSpot>(
                    "recovery-instance",
                    factory => factory.DisableRelocation()
                );
        });
        services.AddSingleton<IZLinkLocationRepository>(store);
        services.AddSingleton(_ => new ZLinkLocationRuntime(options, store, time));
        await using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository = store;
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            var client = provider.GetRequiredService<IZLinkSpotClient>();
            ValueTask<string> CountAsync() =>
                client
                    .RequestToSpot("counter", "next")
                    .InstanceSpot("recovery-instance")
                    .InMesh("recovery-instance")
                    .Async<string>();
            Assert.Equal("1", await CountAsync());
            var catalog = runtime.GetSpotNodeRuntime("recovery-instance").Catalog;
            var activation = Assert.Single(catalog.Spots, spot => spot.SpotId == "counter");
            var discarded = new HashSet<object>();
            locations.ExecutionsDiscarded += executions => discarded.UnionWith(executions);

            store.Fail = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            var health = locations.GetHealthSnapshot();
            Assert.True(health.AdmissionOpen);
            Assert.Contains(activation, health.StoreOutage!.Executions);
            store.Fail = false;
            if (ownWriteDuringOutage || foreignWrite)
            {
                var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("counter");
                var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await store.ReadAuthorityAsync(key)
                );
                var stored = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                    await store.CompareExchangeAuthorityAsync(
                        key,
                        current.Snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            current.Snapshot.Payload,
                            ZLinkAuthorityGenerationTransition.Preserve,
                            null,
                            null
                        )
                    )
                );
                Assert.NotEqual(current.Snapshot.StoreVersion, stored.Snapshot.StoreVersion);
                if (ownWriteDuringOutage)
                    await catalog.RecordAuthorityWriteAsync(key, stored.Snapshot);
            }

            Assert.True(await locations.RenewOwnerLeaseOnceAsync());

            Assert.Null(locations.GetHealthSnapshot().StoreOutage);
            Assert.Equal(foreignWrite, discarded.Contains(activation));
            if (foreignWrite)
                return;
            Assert.Same(activation, Assert.Single(catalog.Spots, spot => spot.SpotId == "counter"));
            Assert.Equal("2", await CountAsync());
        }
        finally
        {
            store.Fail = false;
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Recovery_KeepsActorThatJoinedOrLeftDuringTheOutage(bool join, bool leave)
    {
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        await using var host = await DiscardedAuthorityHost.Start(store, time);
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("room", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("moving", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var spot = Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        Assert.True(host.Runtime.TryGetActorState("moving", out var actor));
        var instance = Assert.IsType<OutageExecutionActor>(actor.Actor);
        ValueTask CountAsync() =>
            actor.ExecuteDispatchAsync(
                _ =>
                {
                    instance.Messages++;
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            );
        async Task JoinAsync() =>
            Assert.True(
                (
                    await spot.JoinActorAsync(instance, ZLinkMessage.Empty, CancellationToken.None)
                ).Accepted
            );
        if (!join)
            await JoinAsync();
        await CountAsync();
        var discarded = new HashSet<object>();
        host.Locations.ExecutionsDiscarded += executions => discarded.UnionWith(executions);

        store.Fail = true;
        Assert.False(await host.Locations.RenewOwnerLeaseOnceAsync());
        var episode = host.Locations.GetHealthSnapshot().StoreOutage!;
        Assert.Contains(actor, episode.Executions);
        await episode.CaptureCompleted.Task;
        store.Fail = false;
        if (join)
            await JoinAsync();
        if (leave)
            await ((IZLinkSpotContext)spot).LeaveActorAsync(instance);
        Assert.Equal(!leave, spot.ContainsActor("moving"));

        Assert.True(await host.Locations.RenewOwnerLeaseOnceAsync());

        Assert.Null(host.Locations.GetHealthSnapshot().StoreOutage);
        Assert.Empty(discarded);
        Assert.Same(instance, actor.Actor);
        await CountAsync();
        Assert.Equal(2, instance.Messages);
    }

    private sealed class RecoveryInstanceSpot(IZLinkInstanceSpotContext context)
        : IZLinkInstanceSpot
    {
        internal int Requests;

        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<RecoveryInstanceHandler>();
    }

    private sealed class RecoveryInstanceHandler
        : IZLinkSpotRequestHandler<RecoveryInstanceSpot, string, string>
    {
        public ValueTask<string> HandleAsync(
            RecoveryInstanceSpot spot,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) => ValueTask.FromResult((++spot.Requests).ToString());
    }

    [Fact]
    public Task Recovery_PublicationPreservesAcceptedActorWork() =>
        VerifyRecoveryBoundary(
            ZLinkUserSpotExecutionMode.SpotWide,
            3,
            false,
            0,
            forceRecoveryPublication: true
        );

    [Fact]
    public Task Recovery_KeepsAcceptedMemberWorkPausedUntilSpotRecovers() =>
        VerifyRecoveryBoundary(
            ZLinkUserSpotExecutionMode.SpotWide,
            3,
            false,
            0,
            verifyMemberRecoveryOrder: true
        );

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Recovery_BeforeAdmissionDeadline_AcceptsRequestsWhileConfirming(
        bool confirmationFails
    )
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        await recovery.FailRenewalAsync();
        var reads = recovery.HoldConfirmationReads();

        var renewal = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await reads.StartedAsync();
        await recovery.AssertAcceptedAsync();

        reads.Release(
            confirmationFails ? new TimeoutException("Confirmation read lost its reply.") : null
        );
        Assert.True(await renewal.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(confirmationFails, locations.GetHealthSnapshot().StoreOutage is not null);
        await recovery.AssertAcceptedAsync();

        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        await recovery.AssertAcceptedAsync();
    }

    [Fact]
    public async Task Recovery_AdmissionDeadlinePassingWhileConfirming_ClosesExecution()
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        await recovery.FailRenewalAsync();
        var reads = recovery.HoldConfirmationReads();
        var renewal = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await reads.StartedAsync();
        await recovery.AssertAcceptedAsync();

        await recovery.PassAdmissionDeadlineAsync(runTimer: true);

        Assert.False(renewal.IsCompleted);
        Assert.False(locations.GetHealthSnapshot().AdmissionOpen);
        await recovery.AssertClosedAsync();

        reads.Release();
        Assert.True(await renewal.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        await recovery.AssertAcceptedAsync();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Recovery_AfterAdmissionDeadlineWithSameToken_ClosesUntilConfirmed(
        bool deadlineTimerRan
    )
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        var owner = locations.OwnerToken;
        await recovery.FailRenewalAsync();
        await recovery.PassAdmissionDeadlineAsync(deadlineTimerRan);
        var reads = recovery.HoldConfirmationReads();

        var renewal = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await reads.StartedAsync();
        Assert.True(locations.GetHealthSnapshot().AdmissionOpen);
        await recovery.AssertClosedAsync();

        reads.Release();
        Assert.True(await renewal.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(owner, locations.OwnerToken);
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        await recovery.AssertAcceptedAsync();
    }

    [Fact]
    public async Task Recovery_BeforeAdmissionDeadline_DiscardsOnlyTheMismatchedObject()
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        await recovery.FailRenewalAsync();
        var reads = recovery.HoldConfirmationReads();
        var renewal = locations.RenewOwnerLeaseOnceAsync().AsTask();
        await reads.StartedAsync();
        await recovery.AssertAcceptedAsync();

        await recovery.ReplaceSpotAuthorityAsync();
        reads.Release();

        Assert.True(await renewal.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, recovery.Spot.ExecutionStatus);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, recovery.Actor.ExecutionStatus);
        await recovery.RequestActorAsync("after");
    }

    [Theory]
    [InlineData("lease-expired")]
    [InlineData("retention-limit")]
    [InlineData("owner-changed")]
    [InlineData("one-mismatched-spot")]
    public async Task DiscardingObjects_WarnsOnceWithTheirCounts(string cause)
    {
        const string category = "Zlink.Framework.Location";
        const string marker = "discard-log-marker";
        using var logs = new BlockingDiagnosticLogger<ZLinkLocationRuntime>(
            marker,
            captured => captured == category
        );
        await using var recovery = await RecoveryRequests.StartAsync(logs);
        var locations = recovery.Host.Locations;
        var captured = locations.CaptureExecutions!();
        var actors = captured.Count(execution => execution is ZLinkActorRuntimeState);
        var spots = captured.Count - actors;
        Assert.True(actors > 0 && spots > 0);
        switch (cause)
        {
            case "lease-expired":
                recovery.Store.Stale = true;
                Assert.False(await locations.RenewOwnerLeaseOnceAsync());
                break;
            case "retention-limit":
                await recovery.FailRenewalAsync();
                await recovery.PassAdmissionDeadlineAsync(runTimer: true);
                var remaining = locations
                    .GetHealthSnapshot()
                    .StoreOutage!.RemainingTime(recovery.Time);
                await recovery.Time.AdvanceMonotonicAndFireTimerAsync(remaining, remaining);
                break;
            case "owner-changed":
                await recovery.FailRenewalAsync();
                var owner = locations.OwnerToken;
                recovery.Store.OwnerLeaseRead = new ZLinkOwnerLeaseReadResult.Found(
                    owner with
                    {
                        LeaseGeneration = owner.LeaseGeneration + 1,
                    },
                    recovery.Time.GetUtcNow() + TimeSpan.FromMinutes(1),
                    recovery.Time.GetUtcNow()
                );
                Assert.False(await locations.RenewOwnerLeaseOnceAsync());
                break;
            default:
                (actors, spots) = (0, 1);
                await recovery.FailRenewalAsync();
                await recovery.ReplaceSpotAuthorityAsync();
                Assert.True(await locations.RenewOwnerLeaseOnceAsync());
                break;
        }

        // The next failed renewal finds the same objects already discarded.
        recovery.Store.Fail = true;
        Assert.False(await locations.RenewOwnerLeaseOnceAsync());
        recovery.Host.Runtime.TelemetrySubmission.LogDiagnostic(
            logs.CreateLogger(category),
            LogLevel.Information,
            null,
            marker
        );
        await logs.WaitUntilBlockedAsync();

        var warning = Assert.Single(logs.Entries, entry => entry.Level == LogLevel.Warning);
        Assert.Equal(actors, Count("ActorCount"));
        Assert.Equal(spots, Count("SpotCount"));

        int Count(string name) =>
            Assert.IsType<int>(Assert.Single(warning.Fields!, field => field.Key == name).Value);
    }

    private sealed class MemberRecoveryOrder
    {
        private readonly TaskCompletionSource _actorConfirmed = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource<bool> _publication = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _admissionOpen = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _applySpot = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal MemberRecoveryOrder(
            ZLinkLocationRuntime locations,
            ControllableTimeProvider time,
            ZLinkActorRuntimeState actor,
            ZLinkSpotActivation spot
        )
        {
            var apply = locations.ApplyRecoveredAuthorityAsync!;
            locations.ApplyRecoveredAuthorityAsync = async (execution, snapshot) =>
            {
                if (ReferenceEquals(execution, spot))
                    await _applySpot.Task;
                await apply(execution, snapshot);
            };
            locations.ExecutionResumed += execution =>
            {
                if (ReferenceEquals(execution, actor))
                    _actorConfirmed.TrySetResult();
            };
            var submit = locations.SubmitRecoveryDescriptorsAsync!;
            locations.SubmitRecoveryDescriptorsAsync = async ct =>
            {
                var confirmations = await submit(ct);
                return new Dictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>(confirmations)
                {
                    [new ZLinkMeshNodeDescriptorKey("other-mesh", confirmations.Keys.First().Rid)] =
                        _publication.Task,
                };
            };
            time.TimerChanging = () =>
            {
                if (_publication.Task.IsCompleted && locations.GetHealthSnapshot().AdmissionOpen)
                    _admissionOpen.TrySetResult();
            };
        }

        internal Task ActorConfirmedAsync() =>
            _actorConfirmed.Task.WaitAsync(TimeSpan.FromSeconds(5));

        internal Task ConfirmOwnerPublicationAsync()
        {
            _publication.TrySetResult(true);
            return _admissionOpen.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }

        internal void Release()
        {
            _publication.TrySetResult(true);
            _applySpot.TrySetResult();
        }
    }

    private static void ObserveFirstClearedOutage(
        ZLinkLocationRuntime locations,
        ControllableTimeProvider time,
        Action<ZLinkLocationRuntimeHealth> observe
    )
    {
        var observed = 0;
        void Observe()
        {
            if (
                locations.GetHealthSnapshot() is { StoreOutage: null } health
                && Interlocked.Exchange(ref observed, 1) == 0
            )
                observe(health);
        }

        time.TimestampRead = Observe;
        time.TimerChanging = Observe;
    }

    private sealed class RecoveryPublicationOrder
    {
        private readonly TaskCompletionSource<bool> _otherPublication = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _finishPublication = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal RecoveryPublicationOrder(
            ZLinkLocationRuntime locations,
            ControllableTimeProvider time,
            ZLinkActorRuntimeState actor
        )
        {
            var published = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var submitDescriptors = locations.SubmitRecoveryDescriptorsAsync!;
            locations.SubmitRecoveryDescriptorsAsync = async ct =>
            {
                var confirmations = await submitDescriptors(ct);
                return new Dictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>(confirmations)
                {
                    [new ZLinkMeshNodeDescriptorKey("other-mesh", confirmations.Keys.First().Rid)] =
                        _otherPublication.Task,
                };
            };
            var mailbox = actor._dispatchMailbox;
            var statusProvider = mailbox.ExecutionAllowed!;
            var selectedThread = 0;
            mailbox._queue.ConsumerSelected = () =>
            {
                mailbox._queue.ConsumerSelected = null;
                Volatile.Write(ref selectedThread, Environment.CurrentManagedThreadId);
            };
            mailbox.ExecutionAllowed = () =>
            {
                var status = statusProvider();
                if (Volatile.Read(ref selectedThread) == Environment.CurrentManagedThreadId)
                {
                    Volatile.Write(ref selectedThread, 0);
                    Console.WriteLine($"Actor mailbox invocation status: {status}");
                    _otherPublication.TrySetResult(true);
                    Assert.True(published.Task.Wait(TimeSpan.FromSeconds(5)));
                }
                return status;
            };
            ObserveFirstClearedOutage(
                locations,
                time,
                health =>
                {
                    Console.WriteLine(
                        $"Outage cleared with AdmissionOpen={health.AdmissionOpen}, actor status: {actor.ExecutionStatus}"
                    );
                    published.TrySetResult();
                    Assert.True(_finishPublication.Task.Wait(TimeSpan.FromSeconds(5)));
                }
            );
        }

        internal void Release()
        {
            _otherPublication.TrySetResult(true);
            _finishPublication.TrySetResult();
        }
    }

    /// <summary>
    /// A host with one steady User Spot and one steady Actor whose routes are already cached, so
    /// the only authority reads after a renewal are the recovery confirmations.
    /// </summary>
    private sealed class RecoveryRequests : IAsyncDisposable
    {
        private const string Mesh = "discarded-authority";
        private const string SpotId = "steady";
        private const string ActorId = "steady-actor";
        private ConfirmationReads? _reads;
        private object? _spotInstance;
        private object? _actorInstance;

        internal required ControllableTimeProvider Time { get; init; }
        internal required OutageLeaseStore Store { get; init; }
        internal required DiscardedAuthorityHost Host { get; init; }
        internal ZLinkSpotActivation Spot { get; private set; } = null!;
        internal ZLinkActorRuntimeState Actor { get; private set; } = null!;

        internal static async Task<RecoveryRequests> StartAsync(ILoggerProvider? logs = null)
        {
            var time = new ControllableTimeProvider();
            var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
            var result = new RecoveryRequests
            {
                Time = time,
                Store = store,
                Host = await DiscardedAuthorityHost.Start(store, time, logs: logs),
            };
            var services = result.Host.Provider;
            await services
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(SpotId, "outage-execution")
                .InMesh(Mesh)
                .Async();
            await services
                .GetRequiredService<IZLinkActorManager>()
                .Create(ActorId, "outage-actor")
                .InMesh(Mesh)
                .Async();
            result.Spot = Assert.Single(result.Host.Runtime.GetSpotNodeRuntime(Mesh).Spots);
            Assert.True(result.Host.Runtime.TryGetActorState(ActorId, out var actor));
            result.Actor = actor;
            result._spotInstance = result.Spot.Spot;
            result._actorInstance = actor.Actor;
            await result.AssertAcceptedAsync();
            return result;
        }

        internal async Task FailRenewalAsync()
        {
            Time.Advance(TimeSpan.FromSeconds(1));
            Store.Fail = true;
            Assert.False(await Host.Locations.RenewOwnerLeaseOnceAsync());
            Store.Fail = false;
            var preserved = Host.Locations.GetHealthSnapshot().StoreOutage!.Executions;
            Assert.Contains(Spot, preserved);
            Assert.Contains(Actor, preserved);
        }

        internal ConfirmationReads HoldConfirmationReads()
        {
            _reads = new ConfirmationReads();
            Store.BeforeAuthorityRead = _reads.WaitAsync;
            return _reads;
        }

        internal async Task PassAdmissionDeadlineAsync(bool runTimer)
        {
            var locations = Host.Locations;
            var deadline = await locations.GetOwnerAdmissionDeadlineAsync(
                locations.OwnerToken,
                Time
            );
            var remaining = deadline!.Value - Time.GetElapsedTime(0);
            if (runTimer)
                await Time.AdvanceMonotonicAndFireTimerAsync(remaining, remaining);
            else
                Time.AdvanceMonotonicWithoutTimers(remaining);
        }

        internal async Task ReplaceSpotAuthorityAsync()
        {
            Store.BeforeAuthorityRead = null;
            var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(SpotId);
            var current = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await Store.ReadAuthorityAsync(key))
                .Snapshot;
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await Store.CompareExchangeAuthorityAsync(
                    key,
                    current.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        current.Payload,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                )
            );
        }

        internal async Task<OutageExecutionReply> RequestActorAsync(string request) =>
            await Host
                .Provider.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(ActorId, request)
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<OutageExecutionReply>();

        private async Task<OutageExecutionReply> RequestSpotAsync() =>
            await Host
                .Provider.GetRequiredService<IZLinkSpotClient>()
                .RequestToSpot(SpotId, "host")
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<OutageExecutionReply>();

        /// <summary>Host requests to both objects and a request sent inside a handler succeed.</summary>
        internal async Task AssertAcceptedAsync()
        {
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, Spot.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, Actor.ExecutionStatus);
            await RequestActorAsync("host");
            var direct = await RequestSpotAsync();
            var relayed = await RequestActorAsync(
                OutageExecutionActorRequestHandler.RelayPrefix + SpotId
            );
            Assert.Equal(direct.Count + 1, relayed.Count);
            Assert.Same(_spotInstance, Spot.Spot);
            Assert.Same(_actorInstance, Actor.Actor);
        }

        internal async Task AssertClosedAsync()
        {
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, Spot.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, Actor.ExecutionStatus);
            await AssertRefusedAsync(() => RequestActorAsync("host"));
            await AssertRefusedAsync(RequestSpotAsync);

            static async Task AssertRefusedAsync(Func<Task> request) =>
                Assert.Equal(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    (await Assert.ThrowsAsync<ZLinkFrameworkException>(request)).Kind
                );
        }

        public ValueTask DisposeAsync()
        {
            _reads?.Release();
            return Host.DisposeAsync();
        }
    }

    /// <summary>Holds the confirmation reads of the preserved Spot and Actor.</summary>
    private sealed class ConfirmationReads
    {
        private const int Expected = 2;
        private readonly TaskCompletionSource _started = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource<Exception?> _release = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private int _count;

        internal Task StartedAsync() => _started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        internal void Release(Exception? firstReadFailure = null) =>
            _release.TrySetResult(firstReadFailure);

        internal async ValueTask WaitAsync()
        {
            var read = Interlocked.Increment(ref _count);
            if (read > Expected)
                return;
            if (read == Expected)
                _started.TrySetResult();
            if (await _release.Task is { } failure && read == 1)
                throw failure;
        }
    }
}
