using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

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
                var payload = current.Snapshot.Payload;
                if (foreignWrite)
                {
                    Assert.True(
                        ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                            payload.Span,
                            out var instance
                        )
                    );
                    payload = ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                        instance with
                        {
                            StableType = "written-by-another-host",
                        }
                    );
                }
                var stored = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                    await store.CompareExchangeAuthorityAsync(
                        key,
                        current.Snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            payload,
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

        try
        {
            store.Fail = true;
            Assert.False(await host.Locations.RenewOwnerLeaseOnceAsync());
            var episode = host.Locations.GetHealthSnapshot().StoreOutage!;
            Assert.Contains(actor, episode.Executions);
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
        finally
        {
            store.Fail = false;
        }
    }

    [Fact]
    public async Task RecordedAuthority_ChangesOnlyForTheTrackedOwnership()
    {
        var time = new ControllableTimeProvider();
        await using var host = await DiscardedAuthorityHost.Start(
            new ZLinkInMemoryLocationStore(time),
            time
        );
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
        var locations = host.Runtime.LocationLifecycle!;
        var actors = locations.ActorOwnership;
        await VerifyAsync(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("room"),
            () => locations.SpotLocations.ReadPreservedAuthorityAsync(spot)
        );
        await VerifyAsync(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey("moving"),
            () => actors.ReadPreservedAuthorityAsync(actor)
        );

        // The Actor left this host and returned under a later owner generation.
        var left = (await actors.ReadPreservedAuthorityAsync(actor))!;
        var returned = left with
        {
            StoreVersion = "returned",
            AuthorityOwnerGeneration = left.AuthorityOwnerGeneration + 2,
        };
        await AdoptAsync(returned);
        Assert.Equal(returned, await actors.ReadPreservedAuthorityAsync(actor));
        // An older owner generation does not replace the record.
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() => AdoptAsync(left).AsTask());
        await actors.UpdateTrackedSnapshotAsync("moving", left);
        Assert.Equal(returned, await actors.ReadPreservedAuthorityAsync(actor));

        async Task VerifyAsync(
            ZLinkAuthorityKey key,
            Func<ValueTask<ZLinkAuthoritySnapshot?>> readRecorded
        )
        {
            var recorded = (await readRecorded())!;
            var write = recorded with { StoreVersion = "own-write" };
            foreach (
                var other in new[]
                {
                    write with
                    {
                        ObjectGeneration = write.ObjectGeneration + 1,
                    },
                    write with
                    {
                        AuthorityOwnerGeneration = write.AuthorityOwnerGeneration + 1,
                    },
                    write with
                    {
                        OwnerId = "another-host",
                    },
                }
            )
            {
                await locations.RecordAuthorityWriteAsync(key, other);
                Assert.Equal(recorded, await readRecorded());
            }
            await locations.RecordAuthorityWriteAsync(key, write);
            Assert.Equal(write, await readRecorded());
        }

        ValueTask AdoptAsync(ZLinkAuthoritySnapshot snapshot) =>
            actors.AdoptCommittedActorAuthorityAsync(
                "moving",
                actor.ActorType!,
                actor.NativeActorRef!.Value.ToNative("discarded-authority"),
                snapshot,
                null
            );
    }

    [Fact]
    public async Task RelocationFailedBeforeCapture_KeepsTheRecordOfTheRunningLeave()
    {
        var timeout = TimeSpan.FromSeconds(30);
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        await using var host = await DiscardedAuthorityHost.Start(
            store,
            time,
            relocateActors: true
        );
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
        Assert.True(
            (
                await spot.JoinActorAsync(instance, ZLinkMessage.Empty, CancellationToken.None)
            ).Accepted
        );
        var local = Assert.Single(
            (await store.ListMeshNodesAsync("discarded-authority", default)).Items
        );
        var handlerStarted = Signal();
        var releaseLeave = Signal();
        var moveStarted = Signal();
        var failureRead = Signal();
        var releaseFailureRead = Signal();
        var handler = spot
            ._serial.ExecuteActorAsync(
                "moving",
                async (room, member, _) =>
                {
                    handlerStarted.SetResult();
                    await releaseLeave.Task;
                    await ((IZLinkSpotContext)room).LeaveActorAsync(member);
                },
                instance,
                CancellationToken.None
            )
            .AsTask();
        await handlerStarted.Task.WaitAsync(timeout);
        var reads = 0;
        store.AroundAuthorityRead = async (_, afterRead) =>
        {
            if (!afterRead)
                return;
            if (Interlocked.Increment(ref reads) == 1)
            {
                moveStarted.SetResult();
                return;
            }
            store.AroundAuthorityRead = null;
            failureRead.SetResult();
            await releaseFailureRead.Task;
        };
        using var move = new CancellationTokenSource();
        var relocation = host
            .Runtime.StandaloneActorRelocationRuntime.RelocateSourceAsync(
                actor,
                local with
                {
                    Rid = RoutingId.From("another-host"),
                },
                DateTimeOffset.UtcNow + timeout,
                move.Token
            )
            .AsTask();
        try
        {
            // The running handler holds the turn, so the move fails before its capture. The read
            // that follows the failure has its reply, and the handler leaves the Spot now.
            await moveStarted.Task.WaitAsync(timeout);
            await move.CancelAsync();
            await failureRead.Task.WaitAsync(timeout);
            releaseLeave.SetResult();
            await handler.WaitAsync(timeout);
        }
        finally
        {
            releaseLeave.TrySetResult();
            releaseFailureRead.TrySetResult();
        }
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => relocation);
        Assert.False(spot.ContainsActor("moving"));

        var stored = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(ZLinkActorAuthorityPayloadCodec.AuthorityKey("moving"))
        );
        Assert.Equal(
            stored.Snapshot.StoreVersion,
            (
                await host.Runtime.LocationLifecycle!.ActorOwnership.ReadPreservedAuthorityAsync(
                    actor
                )
            )?.StoreVersion
        );

        static TaskCompletionSource Signal() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    [Fact]
    public async Task RelocationWrite_WaitsForTheMembershipWriteOfTheSameActor()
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
        var actors = host.Runtime.LocationLifecycle!.ActorOwnership;
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey("moving");
        var committed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReply = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        store.AfterMembershipCommit = async () =>
        {
            store.AfterMembershipCommit = null;
            committed.SetResult();
            await releaseReply.Task;
        };
        var join = spot.JoinActorAsync(actor.Actor!, ZLinkMessage.Empty, CancellationToken.None)
            .AsTask();
        Task<ZLinkAuthorityCompareExchangeResult> relocation;
        try
        {
            await committed.Task.WaitAsync(TimeSpan.FromSeconds(30));
            var current = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot;
            relocation = actors
                .CompareExchangeAuthorityAsync(
                    store,
                    key,
                    current.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        current.Payload,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    ),
                    CancellationToken.None
                )
                .AsTask();

            // The membership reply is pending, so the relocation write has not reached the Store.
            Assert.Equal(
                current.StoreVersion,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                    .Snapshot.StoreVersion
            );
        }
        finally
        {
            releaseReply.TrySetResult();
        }
        Assert.True((await join).Accepted);
        var stored = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(await relocation);
        Assert.Equal(
            stored.Snapshot.StoreVersion,
            (await actors.ReadPreservedAuthorityAsync(actor))?.StoreVersion
        );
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
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, true)]
    [InlineData(true, true, true)]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    public async Task Recovery_BeforeAdmissionDeadline_AcceptsRequestsWhileConfirming(
        bool confirmationFails,
        bool retention,
        bool member
    )
    {
        await using var recovery = await RecoveryRequests.StartAsync(
            retention: retention,
            member: member
        );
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
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(int.MaxValue)]
    public async Task Recovery_OwnWritesBetweenConfirmationReads_KeepTheActor(int writes)
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        var discarded = ObserveDiscards(locations);
        await recovery.FailRenewalAsync();
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(recovery.Actor.ActorId);
        var writing = 0;
        var written = 0;
        recovery.Store.AroundAuthorityRead = async (read, afterRead) =>
        {
            // Each write lands between the record read and the Store read that follows it.
            if (
                read != key
                || afterRead
                || written >= writes
                || Interlocked.Exchange(ref writing, 1) != 0
            )
                return;
            if (recovery.Spot.ContainsActor(recovery.Actor.ActorId))
                await recovery.LeaveAsync();
            else
                await recovery.JoinAsync();
            // Endless writes end with the confirmation's own time limit.
            if (++written == 8)
                recovery.Time.Advance(new ZLinkLocationOptions().OwnerLeaseRenewTimeout);
            Volatile.Write(ref writing, 0);
        };

        await locations.RenewOwnerLeaseOnceAsync();

        Assert.Equal(Math.Min(writes, 8), written);
        Assert.Equal(writes > 8, locations.GetHealthSnapshot().StoreOutage is not null);
        Assert.Empty(discarded);
        recovery.Store.AroundAuthorityRead = null;
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        Assert.Empty(discarded);
        await recovery.AssertAcceptedAsync();
    }

    [Theory]
    [InlineData(false, 1)]
    [InlineData(false, 2)]
    [InlineData(true, 1)]
    [InlineData(true, 2)]
    public async Task Recovery_OlderStoreReadDoesNotReplaceANewerOwnWrite(bool spot, int read)
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        object execution = spot ? recovery.Spot : recovery.Actor;
        var key = RecoveryRequests.AuthorityKey(execution);
        await recovery.FailRenewalAsync();
        // A relocation cleanup rewrote the record without telling this host.
        await WriteSamePayloadAsync(record: false);
        var reads = 0;
        recovery.Store.AroundAuthorityRead = async (observed, afterRead) =>
        {
            // This host writes and records right after the numbered Store read.
            if (observed == key && afterRead && ++reads == read)
                await WriteSamePayloadAsync(record: true);
        };

        Assert.True(await locations.RenewOwnerLeaseOnceAsync());

        recovery.Store.AroundAuthorityRead = null;
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        Assert.Equal(
            (await recovery.ReadAuthorityAsync(execution))!.StoreVersion,
            (await locations.ReadPreservedAuthorityAsync!(execution))!.StoreVersion
        );
        await recovery.EndObjectsAsync();

        async Task WriteSamePayloadAsync(bool record)
        {
            var current = (await recovery.ReadAuthorityAsync(execution))!;
            var stored = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await recovery.Store.CompareExchangeAuthorityAsync(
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
            if (record)
                await recovery.Host.Runtime.LocationLifecycle!.RecordAuthorityWriteAsync(
                    key,
                    stored.Snapshot
                );
        }
    }

    [Theory]
    [InlineData("actor")]
    [InlineData("joined-actor")]
    [InlineData("spot")]
    [InlineData("instance-spot")]
    public async Task NewOwnerToken_DiscardsObjectsCreatedDuringTheOutage(string kind)
    {
        await using var recovery = await RecoveryRequests.StartAsync(instanceSpots: true);
        var locations = recovery.Host.Locations;
        var client = recovery.Host.Provider.GetRequiredService<IZLinkSpotClient>();
        await recovery.FailRenewalAsync();
        object created;
        switch (kind)
        {
            case "spot":
                created = await recovery.CreateSpotAsync("created");
                break;
            case "instance-spot":
                Assert.Equal("1", await CountInstanceAsync());
                created = Assert.Single(
                    recovery.Host.Runtime.GetSpotNodeRuntime("discarded-authority").Catalog.Spots,
                    item => item.SpotId == "created"
                );
                break;
            default:
                var actor = await recovery.CreateActorAsync("created");
                if (kind == "joined-actor")
                    Assert.True(
                        (
                            await recovery.Spot.JoinActorAsync(
                                actor.Actor!,
                                ZLinkMessage.Empty,
                                CancellationToken.None
                            )
                        ).Accepted
                    );
                created = actor;
                break;
        }
        var original = locations.OwnerToken;
        Assert.Equal(
            original.LeaseGeneration,
            (await recovery.ReadAuthorityAsync(created))!.OwnerLeaseGeneration
        );
        Assert.DoesNotContain(created, locations.GetHealthSnapshot().StoreOutage!.Executions);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, StatusOf(created));
        var claims = recovery.Store.Claims;
        int? claimsAtDiscard = null;
        locations.ExecutionsDiscarded += executions =>
        {
            if (executions.Contains(created))
                claimsAtDiscard ??= recovery.Store.Claims;
        };
        var discarded = ObserveDiscards(locations);

        await recovery.ReplaceOwnerTokenAsync();

        await locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        Assert.Same(created, Assert.Single(discarded));
        // The discard precedes the claim, so the new token never admits work for this object.
        Assert.Equal(claims, claimsAtDiscard);
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, StatusOf(created));
        foreach (var preserved in new object[] { recovery.Spot, recovery.Actor })
            Assert.Equal(
                locations.OwnerToken.LeaseGeneration,
                (await recovery.ReadAuthorityAsync(preserved))!.OwnerLeaseGeneration
            );
        await recovery.AssertAcceptedAsync();

        ValueTask<string> CountInstanceAsync() =>
            client
                .RequestToSpot("created", "next")
                .InstanceSpot("recovery-instance")
                .InMesh("discarded-authority")
                .Async<string>();
    }

    [Theory]
    [InlineData("source-actor")]
    [InlineData("source-spot")]
    [InlineData("source-spot-with-member")]
    [InlineData("target-actor")]
    public async Task NewOwnerToken_DiscardsARelocatingObjectOnlyWhenItReopens(string kind)
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        var runtime = recovery.Host.Runtime;
        var discarded = ObserveDiscards(locations);
        var moving = new List<object>();
        Func<Task> settle;
        if (kind.StartsWith("source-spot", StringComparison.Ordinal))
        {
            var spot = await recovery.CreateSpotAsync("moving");
            moving.Add(spot);
            ZLinkActorRuntimeState? member = null;
            if (kind == "source-spot-with-member")
            {
                member = await recovery.CreateActorAsync("moving-member");
                moving.Add(member);
                Assert.True(
                    (
                        await spot.JoinActorAsync(
                            member.Actor!,
                            ZLinkMessage.Empty,
                            CancellationToken.None
                        )
                    ).Accepted
                );
            }
            var seal = await spot.SealRelocationAsync(CancellationToken.None);
            settle = async () =>
            {
                Assert.True(await spot.AbortRelocationAsync(seal));
                if (member is not null)
                    await runtime.RestoreStandaloneActorRelocationSourceAsync(
                        member,
                        "discarded-authority"
                    );
            };
        }
        else
        {
            var actor = await recovery.CreateActorAsync("moving");
            moving.Add(actor);
            if (kind == "source-actor")
            {
                await actor.BeginHandoffCaptureAsync(CancellationToken.None);
                settle = () =>
                    runtime
                        .RestoreStandaloneActorRelocationSourceAsync(actor, "discarded-authority")
                        .AsTask();
            }
            else
            {
                const string handoffId = "moving-handoff";
                var generation = actor.NativeActorRef!.Value.Generation;
                actor.Handoff.BeginCanonicalMaintenanceImport(handoffId, []);
                actor.Handoff.MarkAuthorityCommitted(handoffId, generation, generation);
                _ = actor.Handoff.PrepareCanonicalMaintenanceReplay(handoffId);
                settle = () => runtime.OpenTransferredActorDispatchAsync(actor, handoffId).AsTask();
            }
        }
        await recovery.FailRenewalAsync();
        Assert.False(locations.GetHealthSnapshot().StoreOutage!.Executions.Overlaps(moving));
        var original = locations.OwnerToken;

        await recovery.ReplaceOwnerTokenAsync();

        Assert.Empty(discarded);
        foreach (var execution in moving)
            Assert.Equal(
                original.LeaseGeneration,
                (await recovery.ReadAuthorityAsync(execution))!.OwnerLeaseGeneration
            );
        await settle();
        await locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        Assert.True(discarded.SetEquals(moving));
        Assert.All(
            moving,
            execution => Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, StatusOf(execution))
        );
        await recovery.AssertAcceptedAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NewOwnerToken_ClosesAnInstanceSpotDuringItsFirstMessage(bool yields)
    {
        await using var recovery = await RecoveryRequests.StartAsync(instanceSpots: true);
        var locations = recovery.Host.Locations;
        var probe = recovery.Host.Probe;
        var discarded = ObserveDiscards(locations);
        await recovery.FailRenewalAsync();
        var first = recovery
            .Host.Provider.GetRequiredService<IZLinkSpotClient>()
            .RequestToSpot("held", yields ? HeldInstanceHandler.Yield : "hold")
            .InstanceSpot("held-instance")
            .InMesh("discarded-authority")
            .Async<string>()
            .AsTask();
        await probe.FirstMessageEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var spot = Assert.Single(
            recovery.Host.Runtime.GetSpotNodeRuntime("discarded-authority").Catalog.Spots,
            item => item.SpotId == "held"
        );
        Assert.True(spot._serial.IsPreparing);
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        locations.ExecutionsDiscarded += executions =>
        {
            if (executions.Contains(spot))
                ended.TrySetResult();
        };

        await recovery.ReplaceOwnerTokenAsync();

        Assert.Empty(discarded);
        Assert.Equal(ZLinkObjectExecutionStatus.Settling, spot.ExecutionStatus);
        var secondRan = false;
        var second = spot
            ._serial.ExecuteApplicationCallbackAsync(
                (_, _, _) =>
                {
                    secondRan = true;
                    return ValueTask.CompletedTask;
                },
                0,
                CancellationToken.None
            )
            .AsTask();
        // A first message that yielded frees the queue, so the second one ends before it resumes.
        if (yields)
            await AssertFailsWithAsync(ZLinkFrameworkErrorKind.NotFound, second);
        Assert.False(probe.FirstMessageFinished.Task.IsCompleted);
        probe.ReleaseFirstMessage.SetResult();
        await probe.FirstMessageFinished.Task.WaitAsync(TimeSpan.FromSeconds(5));
        if (!yields)
            await AssertFailsWithAsync(ZLinkFrameworkErrorKind.NotFound, second);
        Assert.False(secondRan);
        // The activation cannot write its completion with the old token, and still ends in a discard.
        await ended.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        Assert.Same(spot, Assert.Single(discarded));
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
        // The completion record failed, so the first caller may get an error, but it gets an answer.
        await Task.WhenAny(first).WaitAsync(TimeSpan.FromSeconds(5));
        await recovery.AssertAcceptedAsync();
    }

    [Fact]
    public async Task NewOwnerToken_DiscardsAMemberWhosePerActorSpotMovesOnlyItsShell()
    {
        await using var recovery = await RecoveryRequests.StartAsync(perActorSpots: true);
        var locations = recovery.Host.Locations;
        var spot = await recovery.CreateSpotAsync("shell", "per-actor-execution");
        var member = await recovery.CreateActorAsync("shell-member");
        Assert.True(
            (
                await spot.JoinActorAsync(member.Actor!, ZLinkMessage.Empty, CancellationToken.None)
            ).Accepted
        );
        var seal = await spot.TrySealPerActorShellRelocationAsync();
        Assert.NotNull(seal);
        // The moving shell leaves its member running.
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, StatusOf(member));
        var discarded = ObserveDiscards(locations);
        await recovery.FailRenewalAsync();

        await recovery.ReplaceOwnerTokenAsync();

        await locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        Assert.Same(member, Assert.Single(discarded));
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, StatusOf(member));
        Assert.True(await spot.AbortRelocationAsync(seal));
        Assert.Contains(spot, discarded);
        await recovery.AssertAcceptedAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NewOwnerToken_HeldRequestOfADiscardedSourceEndsWithUnavailable(bool member)
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var runtime = recovery.Host.Runtime;
        var spot = member ? await recovery.CreateSpotAsync("moving") : null;
        var actor = await recovery.CreateActorAsync("moving-actor");
        if (spot is not null)
            Assert.True(
                (
                    await spot.JoinActorAsync(
                        actor.Actor!,
                        ZLinkMessage.Empty,
                        CancellationToken.None
                    )
                ).Accepted
            );
        var instance = Assert.IsType<OutageExecutionActor>(actor.Actor);
        await recovery.RequestActorAsync(actor);
        Assert.Equal(1, instance.Messages);
        var seal = spot is null ? null : await spot.SealRelocationAsync(CancellationToken.None);
        if (spot is null)
            await actor.BeginHandoffCaptureAsync(CancellationToken.None);
        var held = await recovery.HoldRequestAsync(actor);
        await recovery.FailRenewalAsync();
        await recovery.ReplaceOwnerTokenAsync();
        Assert.False(held.IsCompleted);

        if (spot is not null)
            Assert.True(await spot.AbortRelocationAsync(seal!));
        await runtime.RestoreStandaloneActorRelocationSourceAsync(actor, "discarded-authority");

        // The request itself allows 30 seconds, so this answer is not its timeout.
        await AssertFailsWithAsync(ZLinkFrameworkErrorKind.Unavailable, held);
        Assert.Equal(1, instance.Messages);
        await recovery.AssertAcceptedAsync();
    }

    [Fact]
    public async Task NewOwnerToken_ReplacedWhileARelocatedActorReopens_DiscardsIt()
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var runtime = recovery.Host.Runtime;
        var locations = recovery.Host.Locations;
        var discarded = ObserveDiscards(locations);
        var actor = await recovery.CreateActorAsync("moving");
        var instance = Assert.IsType<OutageExecutionActor>(actor.Actor);
        await recovery.RequestActorAsync(actor);
        Assert.Equal(1, instance.Messages);
        await actor.BeginHandoffCaptureAsync(CancellationToken.None);
        var held = await recovery.HoldRequestAsync(actor);
        await recovery.FailRenewalAsync();
        Exception? heldError = null;

        await locations.ReopenRelocatedAsync(
            actor,
            async () =>
            {
                await recovery.ReplaceOwnerTokenAsync();
                await runtime.RestoreHeldRelocationFramesAsync(actor, "discarded-authority");
                // The held request ends before the reopen returns, so no later step decides it.
                heldError = await Record.ExceptionAsync(() =>
                    held.WaitAsync(TimeSpan.FromSeconds(10))
                );
            }
        );

        Assert.Equal(1, instance.Messages);
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            Assert.IsType<ZLinkFrameworkException>(heldError).Kind
        );
        await locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        Assert.Same(actor, Assert.Single(discarded));
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, StatusOf(actor));
        Assert.False(runtime.TryGetActorState(actor.ActorId, out _));
        await recovery.AssertAcceptedAsync();
    }

    [Fact]
    public async Task NewOwnerToken_ReplacedWhileARelocatedSpotOpens_DiscardsIt()
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        var discarded = ObserveDiscards(locations);
        var spot = await recovery.CreateSpotAsync("moving");
        var instance = Assert.IsType<DiscardedAuthoritySpot>(spot.Spot);
        await spot.AddTimer<DiscardedAuthorityTick>("moving", TimeSpan.FromSeconds(12));
        var seal = await spot.SealRelocationAsync(CancellationToken.None);
        await recovery.FailRenewalAsync();
        var statusAfterReplacement = ZLinkObjectExecutionStatus.Allowed;

        // The timer became due while the Spot was sealed, and it resumes after this step.
        Assert.True(
            await spot.OpenRelocationTargetAdmissionAsync(
                seal,
                static () => { },
                async () =>
                {
                    await recovery.ReplaceOwnerTokenAsync();
                    statusAfterReplacement = spot.ExecutionStatus;
                }
            )
        );

        // The discard ends before the first assertion, so a failure does not leave it running.
        await locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, statusAfterReplacement);
        Assert.Same(spot, Assert.Single(discarded));
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
        Assert.Equal(0, instance.Ticks);
        await recovery.AssertAcceptedAsync();
    }

    [Fact]
    public async Task Recovery_SameTokenRenewal_ReopensAnActorWhoseRelocationEndedWhileAdmissionWasClosed()
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        var original = locations.OwnerToken;
        var discarded = ObserveDiscards(locations);
        var actor = await recovery.CreateActorAsync("moving");
        var instance = Assert.IsType<OutageExecutionActor>(actor.Actor);
        await actor.BeginHandoffCaptureAsync(CancellationToken.None);
        var held = await recovery.HoldRequestAsync(actor);
        await recovery.FailRenewalAsync();
        recovery.Store.Fail = true;
        await recovery.PassAdmissionDeadlineAsync(runTimer: false);

        await recovery.Host.Runtime.RestoreStandaloneActorRelocationSourceAsync(
            actor,
            "discarded-authority"
        );

        await AssertFailsWithAsync(ZLinkFrameworkErrorKind.Unavailable, held);
        Assert.Equal(0, instance.Messages);
        recovery.Store.Fail = false;
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        Assert.Equal(original, locations.OwnerToken);
        Assert.Empty(discarded);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, StatusOf(actor));
        Assert.NotEqual(ZLinkFrameworkErrorKind.Unavailable, actor.BoundSessionPushFailure());
        await recovery.RequestActorAsync(actor);
        Assert.Equal(1, instance.Messages);
        await recovery.AssertAcceptedAsync();
    }

    [Fact]
    public async Task Discard_WhenTheReplyToAHeldRequestFails_StillEndsTheActorAndItsAuthority()
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var runtime = recovery.Host.Runtime;
        var actor = await recovery.CreateActorAsync("moving");
        var source = actor.NativeActorRef!.Value;
        await actor.BeginHandoffCaptureAsync(CancellationToken.None);
        // The reply to another node needs a reply capability, and this request carries none.
        var caller = RoutingId.From("caller-node");
        using var request = new ZLinkSpotActorFrame(
            ZLinkApplicationJobOrigin.Remote,
            source,
            source,
            caller,
            RoutingId.From("caller-session"),
            1,
            ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(1, 2),
                MessageFollowHopCount: 0,
                TargetNodeGeneration: 1,
                AuthorityOwnerGeneration: 1,
                OwnerLeaseGeneration: 1
            ),
            new ZlinkStreamHeader(
                ZlinkStreamMessageKind.Request,
                ZlinkStreamCodec.Raw,
                ZlinkStreamHeaderFlags.HasRequestSeq,
                new ZlinkStreamRequestSeq(1),
                "held-request",
                ZlinkStreamMetadata.Empty
            ),
            Message.From([1]),
            1,
            new ZLinkServiceWireCodec.RequestSourceFence("caller", 1, caller, 1)
        );
        request.BindRelocationReplyRoute(1);
        Assert.Equal(ZLinkActorHandoffCaptureResult.Captured, actor.Handoff.TryCapture(request));
        var reported = new System.Collections.Concurrent.ConcurrentQueue<Exception>();
        runtime.ErrorSink.UnhandledCallbackException += reported.Enqueue;

        var error = await Record.ExceptionAsync(() =>
            runtime.DiscardLocationExecutionAsync(actor).AsTask()
        );

        Assert.False(runtime.TryGetActorState(actor.ActorId, out _), error?.ToString());
        Assert.Null(error);
        Assert.Contains(
            reported,
            failure =>
                failure is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.ProtocolError }
        );
        Assert.True(await recovery.Host.Locations.RenewOwnerLeaseOnceAsync());
        Assert.Null(await recovery.ReadAuthorityAsync(actor));
        Assert.NotSame(actor, await recovery.CreateActorAsync("moving"));
        await recovery.AssertAcceptedAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Recovery_WaitsForAMembershipWriteWhoseReplyIsPending(bool leaves)
    {
        await using var recovery = await RecoveryRequests.StartAsync(member: leaves);
        var locations = recovery.Host.Locations;
        var discarded = ObserveDiscards(locations);
        await recovery.FailRenewalAsync();
        var applied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Func<ValueTask> holdReply = async () =>
        {
            applied.TrySetResult();
            await reply.Task;
        };
        if (leaves)
            recovery.Store.AfterLeaveCommit = holdReply;
        else
            recovery.Store.AfterMembershipCommit = holdReply;
        var write = leaves ? recovery.LeaveAsync().AsTask() : recovery.JoinAsync();
        try
        {
            await applied.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(await locations.RenewOwnerLeaseOnceAsync());
            Assert.Empty(discarded);
            Assert.Contains(recovery.Actor, locations.GetHealthSnapshot().StoreOutage!.Executions);
        }
        finally
        {
            reply.TrySetResult();
        }
        await write.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        Assert.Empty(discarded);
        await recovery.AssertAcceptedAsync();
    }

    private static async Task AssertFailsWithAsync(ZLinkFrameworkErrorKind kind, Task work) =>
        Assert.Equal(
            kind,
            (
                await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    work.WaitAsync(TimeSpan.FromSeconds(10))
                )
            ).Kind
        );

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NewOwnerToken_KeepsARelocatingObjectThatReopensWithItsToken(bool spot)
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var discarded = ObserveDiscards(recovery.Host.Locations);
        if (spot)
        {
            var seal = await recovery.Spot.SealRelocationAsync(CancellationToken.None);
            Assert.True(await recovery.Spot.AbortRelocationAsync(seal));
        }
        else
        {
            await recovery.Actor.BeginHandoffCaptureAsync(CancellationToken.None);
            await recovery.Host.Runtime.RestoreStandaloneActorRelocationSourceAsync(
                recovery.Actor,
                "discarded-authority"
            );
        }
        Assert.Empty(discarded);
        await recovery.AssertAcceptedAsync();
    }

    [Fact]
    public async Task NewOwnerToken_ReplacesTheTokenOfAnAlreadyConfirmedObject()
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        var discarded = ObserveDiscards(locations);
        await recovery.FailRenewalAsync();
        var spotKey = RecoveryRequests.AuthorityKey(recovery.Spot);
        recovery.Store.AroundAuthorityRead = (read, _) =>
            read == spotKey
                ? throw new TimeoutException("Confirmation read lost its reply.")
                : ValueTask.CompletedTask;
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        var outage = locations.GetHealthSnapshot().StoreOutage!;
        Assert.Same(recovery.Spot, Assert.Single(outage.Executions));
        recovery.Store.AroundAuthorityRead = null;

        await recovery.ReplaceOwnerTokenAsync();

        Assert.Empty(discarded);
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        foreach (var preserved in new object[] { recovery.Spot, recovery.Actor })
            Assert.Equal(
                locations.OwnerToken.LeaseGeneration,
                (await recovery.ReadAuthorityAsync(preserved))!.OwnerLeaseGeneration
            );
        await recovery.AssertAcceptedAsync();
    }

    private static ZLinkObjectExecutionStatus StatusOf(object execution) =>
        execution is ZLinkActorRuntimeState actor
            ? actor.ExecutionStatus
            : ((ZLinkSpotActivation)execution).ExecutionStatus;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Recovery_KeepsMembersOfAnAbortedSpotRelocation(bool abortedBeforeRecovery)
    {
        const string mesh = "discarded-authority";
        var time = new ControllableTimeProvider();
        var repository = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore(time),
            time
        );
        await using var recovery = await RecoveryRequests.StartAsync(
            member: true,
            time: time,
            repository: repository
        );
        var locations = recovery.Host.Locations;
        var lifecycle = recovery.Host.Runtime.LocationLifecycle!;
        var discarded = ObserveDiscards(locations);
        var source = Assert.Single(await repository.ListAllMeshNodesAsync(mesh));
        var target = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync("target", TimeSpan.FromMinutes(5))
            )
            .Token;
        var targetDescriptor = source with
        {
            Rid = RoutingId.From("target"),
            OwnerId = target.OwnerId,
            LeaseGeneration = target.LeaseGeneration,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    targetDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(recovery.Spot.SpotId);
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(recovery.Actor.ActorId);
        var spot = await ReadAsync(spotKey);
        var actor = await ReadAsync(actorKey);
        var relocationId = Guid.NewGuid();
        var digest = Enumerable.Repeat((byte)0x5a, 32).ToArray();
        ZLinkAuthorityRelocation.Fence sourceFence = new(
            source.Rid.ToHex(),
            source.LifecycleGeneration,
            source.OwnerId,
            checked((ulong)source.LeaseGeneration)
        );
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(
                new ZLinkAggregatePrepareRequest(
                    relocationId,
                    1,
                    [Participant(spotKey, spot), Participant(actorKey, actor)],
                    digest,
                    new ZLinkMeshNodeDescriptorKey(mesh, targetDescriptor.Rid),
                    targetDescriptor.LifecycleGeneration,
                    new ZLinkCapacityVector(
                        1,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.UserSpot,
                            spot.Allocation.StableType,
                            1
                        )
                    ),
                    target
                )
                {
                    Relocation = new ZLinkAuthorityRelocation(
                        relocationId,
                        Pb.RelocationPhase.Prepared,
                        sourceFence,
                        new(
                            targetDescriptor.Rid.ToHex(),
                            targetDescriptor.LifecycleGeneration,
                            target.OwnerId,
                            checked((ulong)target.LeaseGeneration),
                            1
                        ),
                        new(
                            sourceFence.NodeRid,
                            sourceFence.NodeGeneration,
                            sourceFence.OwnerId,
                            sourceFence.OwnerLeaseGeneration,
                            spot.StoreVersion
                        ),
                        Convert.ToHexString(digest).ToLowerInvariant(),
                        1
                    ),
                }
            )
        );
        if (abortedBeforeRecovery)
            await AbortAsync();
        await recovery.FailRenewalAsync();

        Assert.True(await locations.RenewOwnerLeaseOnceAsync());

        Assert.Empty(discarded);
        if (!abortedBeforeRecovery)
        {
            // An open aggregate belongs to the relocation flow: neither kept nor discarded yet.
            var pending = locations.GetHealthSnapshot().StoreOutage;
            Assert.NotNull(pending);
            Assert.Contains(recovery.Actor, pending.Executions);
            await AbortAsync();
            Assert.True(await locations.RenewOwnerLeaseOnceAsync());
            Assert.Empty(discarded);
        }
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        await recovery.AssertAcceptedAsync();
        Assert.Equal(
            (await ReadAsync(actorKey)).StoreVersion,
            (
                await lifecycle.ActorOwnership.ReadPreservedAuthorityAsync(recovery.Actor)
            )!.StoreVersion
        );
        // The first writes after recovery use the versions that recovery recorded.
        await recovery.LeaveAsync();
        await recovery.AssertAcceptedAsync();
        Assert.True(
            await recovery
                .Host.Provider.GetRequiredService<IZLinkSpotManager>()
                .CloseAsync(recovery.SpotAddress)
        );

        // The source aborts its own record, then the aggregate, and then clears its progress. The
        // aggregate cleanup rewrites the member record without telling this host.
        async Task AbortAsync()
        {
            var open = await ReadAsync(spotKey);
            await WriteProgressAsync(
                open,
                open.Relocation! with
                {
                    Phase = Pb.RelocationPhase.Aborted,
                },
                clear: false
            );
            await repository.AbortAggregateAsync(prepared.Fence);
            var aborted = await ReadAsync(spotKey);
            await WriteProgressAsync(aborted, aborted.Relocation!, clear: true);
            Assert.NotEqual(actor.StoreVersion, (await ReadAsync(actorKey)).StoreVersion);
        }

        async Task WriteProgressAsync(
            ZLinkAuthoritySnapshot expected,
            ZLinkAuthorityRelocation progress,
            bool clear
        ) =>
            await lifecycle.RecordAuthorityWriteAsync(
                spotKey,
                Assert
                    .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                        await repository.CompareExchangeAuthorityAsync(
                            spotKey,
                            expected.StoreVersion,
                            new ZLinkAuthorityMutation.Put(
                                expected.Payload,
                                ZLinkAuthorityGenerationTransition.Preserve,
                                null,
                                null
                            )
                            {
                                Relocation = progress,
                                ClearRelocation = clear,
                            }
                        )
                    )
                    .Snapshot
            );

        async Task<ZLinkAuthoritySnapshot> ReadAsync(ZLinkAuthorityKey key) =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(key))
                .Snapshot;

        static ZLinkAggregateParticipant Participant(
            ZLinkAuthorityKey key,
            ZLinkAuthoritySnapshot snapshot
        ) =>
            new(
                key,
                snapshot.StoreVersion,
                ZLinkAuthorityGenerationTransition.NewOwner,
                snapshot.Payload,
                ZLinkAggregateInventory.NoMembershipMutation
            );
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Recovery_SameTokenRenewalsRestartRetentionWhileConfirmationIsLate(
        bool retention
    )
    {
        await using var recovery = await RecoveryRequests.StartAsync(retention: retention);
        var locations = recovery.Host.Locations;
        var discarded = ObserveDiscards(locations);
        await recovery.FailRenewalAsync();
        var originalT = locations.GetHealthSnapshot().StoreOutage!.RemainingTime(recovery.Time);
        recovery.Store.BeforeAuthorityRead = () =>
            throw new TimeoutException("Confirmation read lost its reply.");
        var interval = new ZLinkLocationOptions().OwnerLeaseRenewInterval;

        for (var elapsed = TimeSpan.Zero; elapsed <= originalT; elapsed += interval)
        {
            Assert.True(await recovery.AdvanceToHeartbeatAsync(interval));
            Assert.NotNull(locations.GetHealthSnapshot().StoreOutage);
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, recovery.Spot.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, recovery.Actor.ExecutionStatus);
        }

        Assert.Empty(discarded);
        recovery.Store.BeforeAuthorityRead = null;
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        Assert.Empty(discarded);
        await recovery.AssertAcceptedAsync();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Recovery_RetentionEndsFromTheLastSuccessfulRenewalRequest(bool retention)
    {
        await using var recovery = await RecoveryRequests.StartAsync(retention: retention);
        var locations = recovery.Host.Locations;
        var discarded = ObserveDiscards(locations);
        await recovery.FailRenewalAsync();
        var options = new ZLinkLocationOptions();
        recovery.Store.BeforeAuthorityRead = () =>
            throw new TimeoutException("Confirmation read lost its reply.");
        // The heartbeat is the only renewal here, so its request is the last successful one.
        recovery.Store.HoldRenew = true;
        var renewal = recovery.AdvanceToHeartbeatAsync(options.OwnerLeaseRenewInterval);
        var requested = recovery.Time.GetTimestamp();
        try
        {
            await recovery.Store.RenewStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            recovery.Time.Advance(TimeSpan.FromSeconds(2));
        }
        finally
        {
            recovery.Store.HoldRenew = false;
            recovery.Store.ReleaseRenew.TrySetResult();
        }
        Assert.True(await renewal);
        var lifetime = retention
            ? options.OwnerLeaseTtl + 2 * options.OwnerLeaseFencingMargin
            : options.OwnerLeaseTtl - options.OwnerLeaseFencingMargin;

        recovery.Store.Fail = true;
        Assert.False(await recovery.AdvanceToHeartbeatAsync(options.OwnerLeaseRenewInterval));

        var remaining = lifetime - recovery.Time.GetElapsedTime(requested);
        Assert.Equal(
            remaining,
            locations.GetHealthSnapshot().StoreOutage!.RemainingTime(recovery.Time)
        );
        Assert.False(
            await recovery.AdvanceToHeartbeatAsync(
                remaining - TimeSpan.FromTicks(1),
                storeTime: false
            )
        );
        Assert.Empty(discarded);
        recovery.Time.AdvanceMonotonicWithoutTimers(TimeSpan.FromTicks(1));
        // This response arrives at T. It renews the lease but does not undo the discard.
        recovery.Store.Fail = false;
        await locations.RenewOwnerLeaseOnceAsync();
        Assert.Contains(recovery.Spot, discarded);
        Assert.Contains(recovery.Actor, discarded);
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, recovery.Spot.ExecutionStatus);
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, recovery.Actor.ExecutionStatus);
    }

    [Fact]
    public async Task Recovery_NewClaimKeepsTheOriginalRetentionLimit()
    {
        await using var recovery = await RecoveryRequests.StartAsync();
        var locations = recovery.Host.Locations;
        var discarded = ObserveDiscards(locations);
        var original = locations.OwnerToken;
        await recovery.FailRenewalAsync();
        var episode = locations.GetHealthSnapshot().StoreOutage!;
        var options = new ZLinkLocationOptions();
        recovery.Store.BeforeAuthorityRead = () =>
            throw new TimeoutException("Confirmation read lost its reply.");

        // The heartbeat claims a new token, and the renewal after it renews that token.
        await recovery.AdvanceToHeartbeatAsync(
            episode.RemainingTime(recovery.Time) - options.OwnerLeaseRenewInterval
        );
        Assert.NotEqual(original, locations.OwnerToken);
        recovery.Time.Advance(TimeSpan.FromSeconds(1));
        await locations.RenewOwnerLeaseOnceAsync();

        var remaining = options.OwnerLeaseRenewInterval - TimeSpan.FromSeconds(1);
        Assert.Equal(
            remaining,
            locations.GetHealthSnapshot().StoreOutage!.RemainingTime(recovery.Time)
        );
        Assert.Empty(discarded);
        recovery.Time.AdvanceMonotonicWithoutTimers(remaining);
        await locations.RenewOwnerLeaseOnceAsync();
        Assert.Contains(recovery.Spot, discarded);
        Assert.Contains(recovery.Actor, discarded);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Recovery_DuringClose_LetsTheCloseFinish(
        bool closingReplyPending,
        bool admissionExpired
    )
    {
        const string mesh = "discarded-authority";
        await using var recovery = await RecoveryRequests.StartAsync();
        var host = recovery.Host;
        var store = recovery.Store;
        var manager = host.Provider.GetRequiredService<IZLinkSpotManager>();
        var created = await manager.GetOrCreate("closing", "outage-execution").InMesh(mesh).Async();
        var spot = Assert.Single(
            host.Runtime.GetSpotNodeRuntime(mesh).Spots,
            item => item.SpotId == "closing"
        );
        var discarded = ObserveDiscards(host.Locations);
        await recovery.FailRenewalAsync();
        Assert.Contains(spot, host.Locations.GetHealthSnapshot().StoreOutage!.Executions);
        var closingCommitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReply = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        if (closingReplyPending)
            store.AfterClosingCommit = async () =>
            {
                closingCommitted.TrySetResult();
                await releaseReply.Task;
            };
        var close = manager.CloseAsync(created.Spot).AsTask();
        await (
            closingReplyPending ? closingCommitted.Task : host.Probe.ClosingEntered.Task
        ).WaitAsync(TimeSpan.FromSeconds(5));
        if (admissionExpired)
            await recovery.PassAdmissionDeadlineAsync(runTimer: true);

        Assert.True(await host.Locations.RenewOwnerLeaseOnceAsync());

        // Until the Closing reply arrives, the Spot is neither confirmed nor discarded.
        Assert.Equal(
            closingReplyPending,
            host.Locations.GetHealthSnapshot().StoreOutage?.Executions.Contains(spot) == true
        );
        var heldByGate = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        spot._serial.ActorIngressOwner!.GateOperation = operation =>
        {
            if (operation == ZLinkSerialGateOperation.PausedRestored)
                heldByGate.TrySetResult();
        };
        releaseReply.SetResult();
        host.Probe.ReleaseClosing.SetResult();
        // A Close held by the closed gate goes on after a later heartbeat confirms its Closing write.
        if (closingReplyPending && admissionExpired)
            await heldByGate.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var waited = System.Diagnostics.Stopwatch.StartNew();
        do Assert.True(await host.Locations.RenewOwnerLeaseOnceAsync());
        while (!close.IsCompleted && waited.Elapsed < TimeSpan.FromSeconds(5));
        Assert.True(await close.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(await host.Locations.RenewOwnerLeaseOnceAsync());
        Assert.Null(host.Locations.GetHealthSnapshot().StoreOutage);
        Assert.Empty(discarded);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("closing")
            )
        );
        var recreated = await manager
            .GetOrCreate("closing", "outage-execution")
            .InMesh(mesh)
            .Async();
        Assert.NotEqual(created.Spot.ObjectGeneration, recreated.Spot.ObjectGeneration);
        await recovery.AssertAcceptedAsync();
    }

    [Theory]
    [InlineData("lease-expired", nameof(ZLinkExecutionDiscardReason.LeaseExpired))]
    [InlineData("retention-limit", nameof(ZLinkExecutionDiscardReason.RetentionLimit))]
    [InlineData("retention-limit-confirming", nameof(ZLinkExecutionDiscardReason.RetentionLimit))]
    [InlineData("owner-changed", nameof(ZLinkExecutionDiscardReason.OwnerChanged))]
    [InlineData("one-mismatched-spot", nameof(ZLinkExecutionDiscardReason.OwnerChanged))]
    [InlineData("ended-objects", null)]
    public async Task DiscardingObjects_WarnsOnceWithTheirCounts(string cause, string? reason)
    {
        using var logs = NewDiscardLogs();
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
            case "retention-limit-confirming":
                await recovery.FailRenewalAsync();
                // T passes after the renewal succeeded and before its objects are confirmed.
                var readRecord = locations.ReadPreservedAuthorityAsync!;
                var passed = 0;
                locations.ReadPreservedAuthorityAsync = execution =>
                {
                    if (Interlocked.Exchange(ref passed, 1) == 0)
                        recovery.Time.AdvanceMonotonicWithoutTimers(
                            locations.GetHealthSnapshot().StoreOutage!.RemainingTime(recovery.Time)
                        );
                    return readRecord(execution);
                };
                await locations.RenewOwnerLeaseOnceAsync();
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
            case "one-mismatched-spot":
                (actors, spots) = (0, 1);
                await recovery.FailRenewalAsync();
                await recovery.ReplaceSpotAuthorityAsync();
                Assert.True(await locations.RenewOwnerLeaseOnceAsync());
                break;
            default:
                await recovery.FailRenewalAsync();
                await recovery.EndObjectsAsync();
                Assert.True(await locations.RenewOwnerLeaseOnceAsync());
                Assert.Null(locations.GetHealthSnapshot().StoreOutage);
                break;
        }

        // The next failed renewal finds the same objects already discarded.
        recovery.Store.Fail = true;
        Assert.False(await locations.RenewOwnerLeaseOnceAsync());
        await AssertDiscardWarningAsync(
            recovery.Host,
            logs,
            reason is null ? null : Enum.Parse<ZLinkExecutionDiscardReason>(reason),
            actors,
            spots
        );
    }

    [Fact]
    public async Task DiscardingIsolatedObjects_WarnsOnceWhenLocalDisposalIsRetried()
    {
        const string mesh = "discarded-authority";
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var store = new ZLinkProviderLocationRepository(backing, time);
        using var logs = NewDiscardLogs();
        await using var host = await DiscardedAuthorityHost.Start(store, time, logs: logs);
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("isolated", "outage-execution")
            .InMesh(mesh)
            .Async();
        var dispose = host.Locations.DiscardExecutionsAsync!;
        var attempts = 0;
        host.Locations.DiscardExecutionsAsync = executions =>
            ++attempts == 1
                ? ValueTask.FromException(new IOException("The first local disposal fails."))
                : dispose(executions);
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("isolated");
        await backing.WriteAsync(
            new(
                [],
                [
                    new ZLinkStoreMutation.Put(
                        ZLinkProviderLocationRepository.AuthorityMetaKey(key),
                        "{"u8.ToArray(),
                        null
                    ),
                ]
            )
        );
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            store.ReadTypedAuthorityAsync(key).AsTask()
        );

        Assert.False(await host.Locations.RenewOwnerLeaseOnceAsync());
        Assert.True(await host.Locations.RenewOwnerLeaseOnceAsync());

        Assert.Equal(2, attempts);
        await AssertDiscardWarningAsync(
            host,
            logs,
            ZLinkExecutionDiscardReason.AuthorityIsolated,
            actors: 0,
            spots: 1
        );
    }

    private const string DiscardLogCategory = "Zlink.Framework.Location";
    private const string DiscardLogMarker = "discard-log-marker";

    private static BlockingDiagnosticLogger<ZLinkLocationRuntime> NewDiscardLogs() =>
        new(DiscardLogMarker, category => category == DiscardLogCategory);

    /// <summary>Asserts the only discard warning, or that there is none without a reason.</summary>
    private static async Task AssertDiscardWarningAsync(
        DiscardedAuthorityHost host,
        BlockingDiagnosticLogger<ZLinkLocationRuntime> logs,
        ZLinkExecutionDiscardReason? reason,
        int actors,
        int spots
    )
    {
        host.Runtime.TelemetrySubmission.LogDiagnostic(
            logs.CreateLogger(DiscardLogCategory),
            LogLevel.Information,
            null,
            DiscardLogMarker
        );
        await logs.WaitUntilBlockedAsync();
        var warnings = logs.Entries.Where(entry => entry.Level == LogLevel.Warning).ToArray();
        if (reason is null)
        {
            Assert.Empty(warnings);
            return;
        }
        var warning = Assert.Single(warnings);
        Assert.Equal(reason, Field("Reason"));
        Assert.Equal(actors, Field("ActorCount"));
        Assert.Equal(spots, Field("SpotCount"));

        object? Field(string name) =>
            Assert.Single(warning.Fields!, field => field.Key == name).Value;
    }

    private static HashSet<object> ObserveDiscards(ZLinkLocationRuntime locations)
    {
        var discarded = new HashSet<object>();
        locations.ExecutionsDiscarded += executions => discarded.UnionWith(executions);
        return discarded;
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
            locations.ApplyRecoveredAuthorityAsync = async (execution, snapshot, expected) =>
            {
                if (ReferenceEquals(execution, spot))
                    await _applySpot.Task;
                await apply(execution, snapshot, expected);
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
        private OwnerLeaseRenewalProbe? _renewals;
        private ConfirmationReads? _reads;
        private object? _spotInstance;
        private object? _actorInstance;

        internal required ControllableTimeProvider Time { get; init; }
        internal required OutageLeaseStore Store { get; init; }
        internal required DiscardedAuthorityHost Host { get; init; }
        internal ZLinkSpotActivation Spot { get; private set; } = null!;
        internal ZLinkActorRuntimeState Actor { get; private set; } = null!;
        internal SpotRef SpotAddress { get; private set; }
        internal ActorRef ActorAddress { get; private set; }

        internal static async Task<RecoveryRequests> StartAsync(
            ILoggerProvider? logs = null,
            bool retention = true,
            bool member = false,
            ControllableTimeProvider? time = null,
            IZLinkLocationRepository? repository = null,
            bool instanceSpots = false,
            bool perActorSpots = false
        )
        {
            time ??= new ControllableTimeProvider();
            var store = new OutageLeaseStore(repository ?? new ZLinkInMemoryLocationStore(time));
            var result = new RecoveryRequests
            {
                Time = time,
                Store = store,
                Host = await DiscardedAuthorityHost.Start(
                    store,
                    time,
                    logs: logs,
                    retention: retention,
                    instanceSpots: instanceSpots,
                    perActorSpots: perActorSpots
                ),
            };
            var services = result.Host.Provider;
            result.SpotAddress = (
                await services
                    .GetRequiredService<IZLinkSpotManager>()
                    .GetOrCreate(SpotId, "outage-execution")
                    .InMesh(Mesh)
                    .Async()
            ).Spot;
            result.ActorAddress = Assert
                .IsType<ZLinkActorCreateResult.Created>(
                    await services
                        .GetRequiredService<IZLinkActorManager>()
                        .Create(ActorId, "outage-actor")
                        .InMesh(Mesh)
                        .Async()
                )
                .Actor;
            result.Spot = Assert.Single(result.Host.Runtime.GetSpotNodeRuntime(Mesh).Spots);
            Assert.True(result.Host.Runtime.TryGetActorState(ActorId, out var actor));
            result.Actor = actor;
            result._spotInstance = result.Spot.Spot;
            result._actorInstance = actor.Actor;
            if (member)
                await result.JoinAsync();
            await result.AssertAcceptedAsync();
            return result;
        }

        /// <summary>Destroys the Actor and closes the Spot through their managers.</summary>
        internal async Task EndObjectsAsync()
        {
            Assert.True(
                await Host
                    .Provider.GetRequiredService<IZLinkActorManager>()
                    .DestroyAsync(ActorAddress)
            );
            Assert.True(
                await Host.Provider.GetRequiredService<IZLinkSpotManager>().CloseAsync(SpotAddress)
            );
        }

        internal async Task JoinAsync() =>
            Assert.True(
                (
                    await Spot.JoinActorAsync(
                        Actor.Actor!,
                        ZLinkMessage.Empty,
                        CancellationToken.None
                    )
                ).Accepted
            );

        internal ValueTask LeaveAsync() => ((IZLinkSpotContext)Spot).LeaveActorAsync(Actor.Actor!);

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

        /// <summary>
        /// Advances the clock so that the host's heartbeat is due, and returns whether that one
        /// operation renewed the lease. The test submits no renewal of its own meanwhile. Without
        /// <paramref name="storeTime"/> the lease in the Store does not get older.
        /// </summary>
        internal async Task<bool> AdvanceToHeartbeatAsync(TimeSpan delta, bool storeTime = true)
        {
            var renewals = _renewals ??= new OwnerLeaseRenewalProbe(Host.Locations);
            renewals.Arm();
            if (storeTime)
                Time.Advance(delta);
            else
                Time.AdvanceMonotonic(delta);
            await renewals.SettledAsync();
            return renewals.Renewed;
        }

        /// <summary>Lets the owner lease end and claims a new owner token.</summary>
        internal async Task ReplaceOwnerTokenAsync()
        {
            var options = new ZLinkLocationOptions();
            var original = Host.Locations.OwnerToken;
            var episode = Host.Locations.GetHealthSnapshot().StoreOutage!;
            Time.Advance(
                options.OwnerLeaseTtl
                    + options.OwnerLeaseFencingMargin
                    - Time.GetElapsedTime(episode.LeaseOperationStartedAt)
            );
            // The host's own heartbeat became due. It is the only renewal, as in production: a second
            // one could lose the token replacement of an object to it and discard that object.
            var waited = System.Diagnostics.Stopwatch.StartNew();
            while (!await IsReplacedAsync() && waited.Elapsed < TimeSpan.FromSeconds(5))
                await Task.Delay(1);
            Assert.True(await IsReplacedAsync());

            async Task<bool> IsReplacedAsync() =>
                await Host.Locations.GetOwnerTokenForCleanupAsync() is { } current
                && current != original
                && Host.Locations.GetHealthSnapshot() is { AdmissionOpen: true, StoreOutage: null };
        }

        internal async Task<ZLinkAuthoritySnapshot?> ReadAuthorityAsync(object execution) =>
            (
                await Store.ReadAuthorityAsync(AuthorityKey(execution))
                as ZLinkAuthorityReadResult.Found
            )?.Snapshot;

        internal static ZLinkAuthorityKey AuthorityKey(object execution) =>
            execution is ZLinkActorRuntimeState actor
                ? ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId)
                : ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(
                    ((ZLinkSpotActivation)execution).SpotId
                );

        internal async Task<ZLinkSpotActivation> CreateSpotAsync(
            string id,
            string type = "outage-execution"
        )
        {
            await Host
                .Provider.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(id, type)
                .InMesh(Mesh)
                .Async();
            return Assert.Single(
                Host.Runtime.GetSpotNodeRuntime(Mesh).Spots,
                item => item.SpotId == id
            );
        }

        internal async Task<ZLinkActorRuntimeState> CreateActorAsync(string id)
        {
            await Host
                .Provider.GetRequiredService<IZLinkActorManager>()
                .Create(id, "outage-actor")
                .InMesh(Mesh)
                .Async();
            Assert.True(Host.Runtime.TryGetActorState(id, out var actor));
            return actor;
        }

        // The test clock can pass 30 seconds, but this request ends only by an answer.
        internal async Task<OutageExecutionReply> RequestActorAsync(ZLinkActorRuntimeState actor) =>
            await Host
                .Provider.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actor.ActorId, "host")
                .Timeout(TimeSpan.FromSeconds(30))
                .Async<OutageExecutionReply>();

        /// <summary>Sends a request that the running handoff capture of the Actor holds.</summary>
        internal async Task<Task<OutageExecutionReply>> HoldRequestAsync(
            ZLinkActorRuntimeState actor
        )
        {
            var held = RequestActorAsync(actor);
            var waited = System.Diagnostics.Stopwatch.StartNew();
            while (actor.Handoff.SnapshotFrames().Count == 0 && waited.Elapsed.TotalSeconds < 5)
                await Task.Yield();
            Assert.Single(actor.Handoff.SnapshotFrames());
            return held;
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
            Assert.True(
                ZLinkUserSpotAuthorityPayloadCodec.TryDecode(current.Payload.Span, out var spot)
            );
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await Store.CompareExchangeAuthorityAsync(
                    key,
                    current.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        ZLinkUserSpotAuthorityPayloadCodec.Encode(
                            spot with
                            {
                                StableType = "written-by-another-host",
                            }
                        ),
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
            // A member runs on the Spot's own turn, so only an Actor outside it can relay.
            if (!Spot.ContainsActor(ActorId))
                Assert.Equal(
                    direct.Count + 1,
                    (
                        await RequestActorAsync(
                            OutageExecutionActorRequestHandler.RelayPrefix + SpotId
                        )
                    ).Count
                );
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
