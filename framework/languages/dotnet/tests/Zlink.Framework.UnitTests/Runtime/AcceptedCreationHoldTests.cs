using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

public sealed class AcceptedCreationHoldTests
{
    private const string Mesh = "accepted-create";

    [Fact]
    public async Task DiscardFailureStillAbortsBeforeReleaseAndPreservesTheCreationError()
    {
        var store = new AbortStore();
        var reservation = new ZLinkObjectReservation(
            new ZLinkAuthorityKey("held"),
            "version",
            1,
            1,
            "reservation",
            new ZLinkMeshNodeDescriptorKey(Mesh, RoutingId.From("target")),
            1,
            new ZLinkLocationOwnerToken("owner", 1)
        );
        var original = new InvalidOperationException("Ready preparation failed");
        async Task CreateAsync()
        {
            try
            {
                throw original;
            }
            catch
            {
                await ZLinkCreationSettlement.AbortBeforeCommitAsync(
                    store,
                    reservation,
                    () =>
                    {
                        store.Events.Add("discard");
                        throw new InvalidOperationException("Discard failed");
                    },
                    () => store.Events.Add("release")
                );
                throw;
            }
        }

        Assert.Same(original, await Assert.ThrowsAsync<InvalidOperationException>(CreateAsync));
        Assert.Same(reservation, store.Aborted);
        Assert.Equal(new[] { "discard", "abort", "release" }, store.Events);
    }

    private sealed class AbortStore : ZLinkLocationStoreTestDouble
    {
        internal readonly List<string> Events = new();
        internal ZLinkObjectReservation? Aborted;

        public override ValueTask<ZLinkObjectAbortResult> AbortAsync(
            ZLinkObjectReservation reservation,
            CancellationToken cancellationToken = default
        )
        {
            Events.Add("abort");
            Aborted = reservation;
            return ValueTask.FromResult<ZLinkObjectAbortResult>(
                new ZLinkObjectAbortResult.Aborted()
            );
        }
    }

    [Fact]
    public async Task RemoteSubmissionOutcomeReleasesOnlyReservationsKnownNotToHaveBeenSent()
    {
        const string actorId = "same-actor-id";
        var reservedIds = new HashSet<string> { actorId };
        await ZLinkRequestSubmissionOutcome.AbortIfNotSubmittedAsync(
            true,
            new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected),
            () =>
            {
                reservedIds.Remove(actorId);
                return ValueTask.CompletedTask;
            }
        );
        Assert.DoesNotContain(actorId, reservedIds);

        Assert.True(reservedIds.Add(actorId));
        await ZLinkRequestSubmissionOutcome.AbortIfNotSubmittedAsync(
            true,
            new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DeadlineExceeded, "deadline"),
            () =>
            {
                reservedIds.Remove(actorId);
                return ValueTask.CompletedTask;
            }
        );
        Assert.Contains(actorId, reservedIds);

        var localEncodingFailure = new ArgumentException("invalid local encoding input");
        ZLinkRequestSubmissionOutcome.MarkDefinitelyNotSubmitted(localEncodingFailure);
        await ZLinkRequestSubmissionOutcome.AbortIfNotSubmittedAsync(
            true,
            localEncodingFailure,
            () =>
            {
                reservedIds.Remove(actorId);
                return ValueTask.CompletedTask;
            }
        );
        Assert.DoesNotContain(actorId, reservedIds);
    }

    [Fact]
    public async Task AcceptedActorAndUserSpotCreationResumeOnce()
    {
        foreach (var kind in new[] { "actor", "spot" })
        {
            var clock = new ManualTimeProvider();
            var store = new ReservationStore(new ZLinkInMemoryProviderLocationStore(clock));
            await using var host = await ObjectHost.Start(store, clock);
            var owner = host.Locations.OwnerToken;
            var term = host.Locations.CurrentTerm;
            var leaseKey = ZLinkProviderLocationRepository.OwnerKey(owner.OwnerId);
            var renewal = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var resume = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var opened = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            host.Locations.ExecutionOpened += () => opened.TrySetResult();
            store.Reserved = _ =>
            {
                store.Reserved = null;
                store.BeforeWrite = request =>
                    request
                        .Mutations.OfType<ZLinkStoreMutation.Put>()
                        .Any(row => row.Key == leaseKey)
                        ? SignalAndWaitAsync(renewal, resume.Task)
                        : Task.CompletedTask;
                var options = new ZLinkLocationOptions();
                clock.AdvanceMonotonicOnly(
                    options.OwnerLeaseRenewInterval
                        + options.OwnerLeaseRenewTimeout
                        + TimeSpan.FromTicks(1)
                );
                Assert.False(host.Locations.IsOwnerAdmissionOpen);
            };

            var creation = host.CreateAsync(kind);
            try
            {
                var completed = await Task.WhenAny(renewal.Task, creation);
                if (completed == creation)
                    await creation;
                Assert.NotSame(creation, completed);
                Assert.False(creation.IsCompleted);
                Assert.Equal(0, host.Counts.Total);
            }
            finally
            {
                resume.TrySetResult();
            }

            await opened.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(term, host.Locations.CurrentTerm);
            Assert.Equal(owner, host.Locations.OwnerToken);
            await creation;
            Assert.Equal(1, host.Counts.Total);
        }
    }

    private static async Task SignalAndWaitAsync(TaskCompletionSource signal, Task continuation)
    {
        signal.TrySetResult();
        await continuation;
    }

    private sealed class ReservationStore(IZLinkLocationStore store) : IZLinkLocationStore
    {
        internal Action<ZLinkStoreWriteRequest>? Reserved;
        internal Func<ZLinkStoreWriteRequest, Task>? BeforeWrite;

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => store.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => store.ScanAsync(request, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (BeforeWrite is { } beforeWrite)
                await beforeWrite(request).WaitAsync(cancellationToken);
            var result = await store.WriteAsync(request, cancellationToken);
            if (
                result is ZLinkStoreWriteResult.Applied
                && request
                    .Conditions.OfType<ZLinkStoreCondition.Missing>()
                    .Any(item => item.Key.Value.StartsWith("authority\0", StringComparison.Ordinal))
            )
                Reserved?.Invoke(request);
            return result;
        }
    }

    private sealed class CreationCounts
    {
        internal int Actors;
        internal int Spots;
        internal int Total => Actors + Spots;
    }

    private sealed class Actor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    private sealed class ActorFactory(CreationCounts counts) : IZLinkActorFactory<Actor>
    {
        public ValueTask<Actor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref counts.Actors);
            return ValueTask.FromResult(new Actor(context));
        }
    }

    private sealed class Entry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<Actor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public ValueTask OnJoinedActorAsync(Actor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(Actor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    private sealed class UserSpot : IZLinkSpot
    {
        public UserSpot(IZLinkSpotContext context, CreationCounts counts)
        {
            Context = context;
            Interlocked.Increment(ref counts.Spots);
        }

        public IZLinkSpotContext Context { get; }

        public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            return ValueTask.FromResult(ZLinkSpotCreateResponse.Accept());
        }
    }

    private sealed class ObjectHost(ServiceProvider services) : IAsyncDisposable
    {
        private readonly ZLinkLocationAutoConnectHost _discovery =
            services.GetRequiredService<ZLinkLocationAutoConnectHost>();

        internal ZLinkFrameworkRuntime Runtime { get; } =
            services.GetRequiredService<ZLinkFrameworkRuntime>();
        internal ZLinkLocationRuntime Locations { get; } =
            services.GetRequiredService<ZLinkLocationRuntime>();
        internal CreationCounts Counts { get; } = services.GetRequiredService<CreationCounts>();

        internal static async Task<ObjectHost> Start(
            ReservationStore store,
            ManualTimeProvider clock
        )
        {
            var services = new ServiceCollection().AddSingleton(new CreationCounts());
            services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options.AddLocationStore(store);
                options.AddRelocationStore(new InMemoryRelocationStore());
                options.UseTestTimeProvider(clock);
                var server = options
                    .AddRouteMesh(Mesh)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix("accepted")
                    .SetSpotLimit(100)
                    .Objects()
                    .Server();
                server.AddEntrySpot<Entry>();
                server.AddActorFactory<Actor, ActorFactory>(
                    "member",
                    factory => factory.DisableRelocation()
                );
                server.AddSpotFactory<UserSpot>(
                    "user-spot",
                    factory => factory.StableTypeLimit(100).DisableRelocation()
                );
            });

            var host = new ObjectHost(services.BuildServiceProvider());
            try
            {
                await host.Locations.StartAsync(
                    host.Runtime.PrepareLocationNodeRoutingId(),
                    default
                );
                await host.Runtime.StartAsync(default);
                var state = await host.Runtime.GetStartedStateForRoutingAsync(default);
                await host._discovery.StartAsync(state, default);
                return host;
            }
            catch
            {
                await host.DisposeAsync();
                throw;
            }
        }

        internal async Task CreateAsync(string kind)
        {
            if (kind == "actor")
            {
                var result = await services
                    .GetRequiredService<IZLinkActorManager>()
                    .Create("held-actor", "member")
                    .InMesh(Mesh)
                    .Async();
                Assert.IsType<ZLinkActorCreateResult.Created>(result);
                return;
            }

            var created = await Runtime.GetOrCreate("held-spot", "user-spot").InMesh(Mesh).Async();
            Assert.Equal(ZLinkSpotCreateState.Created, created.State);
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await _discovery.StopAsync(default);
                await Runtime.StopAsync(default);
                await Locations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(default);
                await Locations.StopAsync(default);
            }
            finally
            {
                await services.DisposeAsync();
            }
        }
    }
}
