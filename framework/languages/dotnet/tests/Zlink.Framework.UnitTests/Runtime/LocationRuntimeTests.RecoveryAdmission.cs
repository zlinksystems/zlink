using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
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
}
