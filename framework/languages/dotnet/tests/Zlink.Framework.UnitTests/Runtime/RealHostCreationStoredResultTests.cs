// SPDX-License-Identifier: Elastic-2.0

using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §7: real-host verification for target-owned creation,
/// retained terminal lookup on an unanswered reply, and Rejected reference preservation.
/// </summary>
public sealed class RealHostCreationStoredResultTests
{
    private const string Mesh = "creation-lookup-mesh";
    private const string ActorType = "lookup-actor";
    private const string SpotType = "lookup-spot";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoteActorCreationReadsRetainedResultOnceOnDisconnectedReply(bool accept)
    {
        var suffix = Guid.NewGuid().ToString("N");
        var actorId = $"actor-lookup-{suffix}";
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var targetStore = new TerminalDisconnectStore(rawStore);
        var sourceStore = new TerminalReadCountStore(rawStore);
        await using var harness = await TwoNodeHarness.StartAsync(targetStore, sourceStore);
        LookupEntrySpot.Reset(accept);
        var replyText = accept ? "actor-created-reply" : "actor-rejected-reply";
        targetStore.OnTerminalStored = () => harness.DisconnectSourceFromTarget();
        var actors = harness.SourceProvider.GetRequiredService<IZLinkActorManager>();

        var result = await actors
            .GetOrCreate(actorId, ActorType)
            .InMesh(Mesh)
            .Request(ZLinkMessage.From(new LookupRequest(replyText)))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();

        Assert.Equal(1, LookupEntrySpot.CallbackCount);
        Assert.Equal(1, sourceStore.TerminalReadCount);
        Assert.NotNull(targetStore.LastTerminalKey);
        var storedRaw = Assert.IsType<ZLinkStoreReadResult.Found>(
            await rawStore.ReadAsync(targetStore.LastTerminalKey!.Value)
        );
        Assert.True(
            ZLinkActorCreationTerminalCodec.TryDecode(storedRaw.Value.Bytes, out var storedTerminal)
        );
        var projected = ZLinkActorCreationTerminalCodec.ProjectCompletion(storedTerminal.Creation);
        Assert.NotNull(projected);
        Assert.Equal(actorId, projected.ActorId);
        Assert.True(projected.ObjectGeneration > 0);
        Assert.Empty(await ScanPrefixAsync(rawStore, "creation-request\0"));

        if (accept)
        {
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(result);
            Assert.Equal(actorId, created.Actor.ActorId);
            Assert.Equal(projected.ObjectGeneration, created.Actor.ObjectGeneration);
            Assert.Equal(replyText, created.Reply?.Decode<LookupReply>().Text);
        }
        else
        {
            var rejected = Assert.IsType<ZLinkActorCreateResult.Rejected>(result);
            Assert.Equal(replyText, rejected.Reply?.Decode<LookupReply>().Text);
            Assert.Equal(ActorCreateResult.Rejected, projected.Result);
            Assert.NotNull(storedTerminal.Creation.Case3);
            Assert.Equal(actorId, storedTerminal.Creation.Case3.ActorId);
            Assert.Equal(
                projected.ObjectGeneration,
                storedTerminal.Creation.Case3.ActorObjectGeneration
            );
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoteUserSpotCreationReadsRetainedResultOnceOnDisconnectedReply(bool accept)
    {
        var suffix = Guid.NewGuid().ToString("N");
        var spotId = $"spot-lookup-{suffix}";
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var targetStore = new TerminalDisconnectStore(rawStore);
        var sourceStore = new TerminalReadCountStore(rawStore);
        await using var harness = await TwoNodeHarness.StartAsync(targetStore, sourceStore);
        LookupUserSpot.Reset(accept);
        var replyText = accept ? "spot-created-reply" : "spot-rejected-reply";
        targetStore.OnTerminalStored = () => harness.DisconnectSourceFromTarget();
        var spots = harness.SourceProvider.GetRequiredService<IZLinkSpotManager>();

        var result = await spots
            .GetOrCreate(spotId, SpotType)
            .InMesh(Mesh)
            .Request(new LookupRequest(replyText))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();

        Assert.Equal(1, LookupUserSpot.CallbackCount);
        Assert.Equal(1, sourceStore.TerminalReadCount);
        Assert.NotNull(targetStore.LastTerminalKey);
        var storedRaw = Assert.IsType<ZLinkStoreReadResult.Found>(
            await rawStore.ReadAsync(targetStore.LastTerminalKey!.Value)
        );
        Assert.True(
            ZLinkActorCreationTerminalCodec.TryDecode(storedRaw.Value.Bytes, out var storedTerminal)
        );
        var projected = ZLinkActorCreationTerminalCodec.ProjectCompletion(storedTerminal.Creation);
        Assert.NotNull(projected);
        Assert.Equal(spotId, projected.ActorId);
        Assert.True(projected.ObjectGeneration > 0);
        Assert.Empty(await ScanPrefixAsync(rawStore, "creation-request\0"));

        Assert.Equal(
            accept ? ZLinkSpotCreateState.Created : ZLinkSpotCreateState.Rejected,
            result.State
        );
        Assert.Equal(
            new SpotRef(spotId, projected.ObjectGeneration, Mesh, harness.TargetRid),
            result.Spot
        );
        Assert.Equal(replyText, result.Reply?.Decode<LookupReply>().Text);

        if (!accept)
        {
            // Verify target reply and duplicate replay match the stored Rejected ref and reply.
            Assert.NotNull(storedTerminal.Creation.Case3);
            Assert.Equal(spotId, storedTerminal.Creation.Case3.ActorId);
            Assert.Equal(
                projected.ObjectGeneration,
                storedTerminal.Creation.Case3.ActorObjectGeneration
            );
            var opKey = targetStore.LastTerminalKey!.Value;
            Assert.Contains("creation-terminal\0", opKey.Value, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task LocalUserSpotCreationRespectsCallerDeadlineAndPreservesApplicationException()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        await using var harness = await TwoNodeHarness.StartAsync(rawStore, rawStore);
        var spots = harness.TargetProvider.GetRequiredService<IZLinkSpotManager>();

        // 1. Slow local factory ignoring CancellationToken must still end at the caller deadline.
        var releaseFactory = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        LookupUserSpot.Configure(accept: true, hold: releaseFactory.Task);
        try
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            var deadlineError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await spots
                    .GetOrCreate($"spot-local-deadline-{Guid.NewGuid():N}", SpotType)
                    .InMesh(Mesh)
                    .Request(new LookupRequest("slow"))
                    .Timeout(TimeSpan.FromMilliseconds(250))
                    .Async()
            );
            sw.Stop();
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, deadlineError.Kind);
            Assert.True(
                sw.Elapsed < TimeSpan.FromSeconds(3),
                $"Expected prompt local deadline return, took {sw.Elapsed}."
            );
        }
        finally
        {
            releaseFactory.TrySetResult();
            LookupUserSpot.Reset(true);
        }

        // 2. Local factory application exception must be preserved, not masked by stored terminal.
        LookupUserSpot.Configure(
            accept: true,
            throwError: new InvalidOperationException("local-spot-factory-boom")
        );
        try
        {
            var appError = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await spots
                    .GetOrCreate($"spot-local-app-error-{Guid.NewGuid():N}", SpotType)
                    .InMesh(Mesh)
                    .Request(new LookupRequest("boom"))
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async()
            );
            Assert.Equal("local-spot-factory-boom", appError.Message);
        }
        finally
        {
            LookupUserSpot.Reset(true);
        }
    }

    [Fact]
    public async Task ConcurrentRemoteCreationsAllowSecondCallerAfterFirstRejects()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        await using var harness = await TwoNodeHarness.StartAsync(rawStore, rawStore);
        var actors = harness.SourceProvider.GetRequiredService<IZLinkActorManager>();
        var spots = harness.SourceProvider.GetRequiredService<IZLinkSpotManager>();

        // Actor: first call blocks inside OnCreateActorAsync then rejects; second call runs and creates.
        var actorEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var actorRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        LookupEntrySpot.ConfigureSequence(
            firstEntered: actorEntered,
            firstHold: actorRelease.Task,
            firstAccept: false,
            secondAccept: true
        );
        var actorId = $"actor-concurrent-{Guid.NewGuid():N}";
        var firstActor = actors
            .GetOrCreate(actorId, ActorType)
            .InMesh(Mesh)
            .Request(ZLinkMessage.From(new LookupRequest("first")))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        await actorEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var secondActor = actors
            .GetOrCreate(actorId, ActorType)
            .InMesh(Mesh)
            .Request(ZLinkMessage.From(new LookupRequest("second")))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        await Task.Delay(100);
        actorRelease.TrySetResult();

        var firstActorResult = await firstActor;
        var secondActorResult = await secondActor;
        Assert.IsType<ZLinkActorCreateResult.Rejected>(firstActorResult);
        var createdActor = Assert.IsType<ZLinkActorCreateResult.Created>(secondActorResult);
        Assert.Equal("second", createdActor.Reply?.Decode<LookupReply>().Text);

        // User Spot: same sequence — first rejects while second waits, then second creates cleanly.
        var spotEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var spotRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        LookupUserSpot.ConfigureSequence(
            firstEntered: spotEntered,
            firstHold: spotRelease.Task,
            firstAccept: false,
            secondAccept: true
        );
        var spotId = $"spot-concurrent-{Guid.NewGuid():N}";
        var firstSpot = spots
            .GetOrCreate(spotId, SpotType)
            .InMesh(Mesh)
            .Request(new LookupRequest("first-spot"))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        await spotEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var secondSpot = spots
            .GetOrCreate(spotId, SpotType)
            .InMesh(Mesh)
            .Request(new LookupRequest("second-spot"))
            .Timeout(TimeSpan.FromSeconds(10))
            .Async();
        await Task.Delay(100);
        spotRelease.TrySetResult();

        var firstSpotResult = await firstSpot;
        var secondSpotResult = await secondSpot;
        Assert.Equal(ZLinkSpotCreateState.Rejected, firstSpotResult.State);
        Assert.Equal(ZLinkSpotCreateState.Created, secondSpotResult.State);
        Assert.Equal("second-spot", secondSpotResult.Reply?.Decode<LookupReply>().Text);
    }

    [Fact]
    public async Task ResentRemoteCreationWithSameOperationIdReEntersAfterTransientConflict()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        await using var harness = await TwoNodeHarness.StartAsync(rawStore, rawStore);
        var repository = harness.TargetProvider.GetRequiredService<IZLinkLocationRepository>();
        LookupEntrySpot.Reset(true);
        LookupUserSpot.Reset(true);

        var targetDescriptors = await repository.ListMeshNodesAsync(
            Mesh,
            new ZLinkPageRequest(100)
        );
        var targetDescriptor = Assert.Single(
            targetDescriptors.Items,
            item => item.Rid == harness.TargetRid
        );
        var targetOwner = new ZLinkLocationOwnerToken(
            targetDescriptor.OwnerId,
            targetDescriptor.LeaseGeneration
        );

        var sourceNode = harness.SourceRuntime.GetSpotNodeRuntime(Mesh).Node;
        var targetStatus = harness.TargetRuntime.GetSpotNodeRuntime(Mesh).Node.MeshStatus();
        var deadlineMs = checked(
            (ulong)DateTimeOffset.UtcNow.AddSeconds(10).ToUnixTimeMilliseconds()
        );
        var encodedReq = ZLinkMessage
            .From(new LookupRequest("retry-ok"))
            .Encode(harness.SourceRuntime.Registration.Codecs);

        // 1. ActorCreate: first attempt hits competing reservation -> ActorLocationStale;
        //    after competing reservation aborts, resending with the SAME operationId creates cleanly.
        var actorId = $"actor-dedup-retry-{Guid.NewGuid():N}";
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var competingActor = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.Actor,
                        actorKey,
                        ActorType,
                        ReadOnlyMemory<byte>.Empty,
                        new ZLinkMeshNodeDescriptorKey(Mesh, targetDescriptor.Rid),
                        targetDescriptor.LifecycleGeneration,
                        targetOwner,
                        ZLinkActorAuthorityPayloadCodec.Encode(
                            new ZLinkActorAuthorityPayload(
                                ZLinkActorAuthorityState.Creating,
                                ActorType,
                                actorId,
                                targetDescriptor.EntrySpotId!,
                                targetDescriptor.LifecycleGeneration,
                                ZLinkSpotKind.Entry,
                                targetOwner.OwnerId,
                                checked((ulong)targetOwner.LeaseGeneration),
                                Mesh,
                                targetDescriptor.Rid,
                                targetDescriptor.LifecycleGeneration
                            )
                        ),
                        new ZLinkCapacityVector(1, 0, null)
                    )
                )
            )
            .Reservation;
        var actorOp = new ZLinkCreationOperationId(
            sourceNode.RoutingId,
            sourceNode.MeshStatus().LifecycleGeneration,
            901,
            902
        );
        var firstActorErr = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await sourceNode.CreateActorRemoteAsync(
                harness.TargetRid,
                targetStatus.LifecycleGeneration,
                actorId,
                ActorType,
                actorOp,
                encodedReq.ContentType,
                encodedReq.Payload.Bytes,
                deadlineMs,
                TimeSpan.FromSeconds(5),
                CancellationToken.None
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, firstActorErr.Kind);
        Assert.IsType<ZLinkObjectAbortResult.Aborted>(await repository.AbortAsync(competingActor));

        var secondActor = await sourceNode.CreateActorRemoteAsync(
            harness.TargetRid,
            targetStatus.LifecycleGeneration,
            actorId,
            ActorType,
            actorOp,
            encodedReq.ContentType,
            encodedReq.Payload.Bytes,
            deadlineMs,
            TimeSpan.FromSeconds(5),
            CancellationToken.None
        );
        try
        {
            Assert.NotNull(secondActor.Completion);
            Assert.Equal(ActorCreateResult.Created, secondActor.Completion.Result);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(secondActor.Reply);
        }

        // 2. UserSpotCreate: same sequence — competing reservation -> SpotMoving; after abort,
        //    resending with the SAME operationId creates cleanly.
        var spotId = $"spot-dedup-retry-{Guid.NewGuid():N}";
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var competingSpot = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.UserSpot,
                        spotKey,
                        SpotType,
                        ReadOnlyMemory<byte>.Empty,
                        new ZLinkMeshNodeDescriptorKey(Mesh, targetDescriptor.Rid),
                        targetDescriptor.LifecycleGeneration,
                        targetOwner,
                        ZLinkUserSpotAuthorityPayloadCodec.Encode(
                            new ZLinkUserSpotAuthorityPayload(
                                ZLinkUserSpotAuthorityState.Creating,
                                SpotType,
                                spotId,
                                targetOwner.OwnerId,
                                checked((ulong)targetOwner.LeaseGeneration),
                                Mesh,
                                targetDescriptor.Rid,
                                targetDescriptor.LifecycleGeneration
                            )
                        ),
                        new ZLinkCapacityVector(
                            0,
                            1,
                            new ZLinkSpotTypeCapacityDelta(
                                ZLinkPlacementObjectKind.UserSpot,
                                SpotType,
                                1
                            )
                        )
                    )
                )
            )
            .Reservation;
        var spotOp = new ZLinkCreationOperationId(
            sourceNode.RoutingId,
            sourceNode.MeshStatus().LifecycleGeneration,
            903,
            904
        );
        var firstSpotErr = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await sourceNode.CreateUserSpotAsync(
                harness.TargetRid,
                targetStatus.LifecycleGeneration,
                spotId,
                SpotType,
                spotOp,
                encodedReq.ContentType,
                encodedReq.Payload.Bytes,
                deadlineMs,
                TimeSpan.FromSeconds(5),
                CancellationToken.None
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, firstSpotErr.Kind);
        Assert.IsType<ZLinkObjectAbortResult.Aborted>(await repository.AbortAsync(competingSpot));

        var secondSpot = await sourceNode.CreateUserSpotAsync(
            harness.TargetRid,
            targetStatus.LifecycleGeneration,
            spotId,
            SpotType,
            spotOp,
            encodedReq.ContentType,
            encodedReq.Payload.Bytes,
            deadlineMs,
            TimeSpan.FromSeconds(5),
            CancellationToken.None
        );
        try
        {
            Assert.NotNull(secondSpot.Completion);
            Assert.Equal(UserSpotCreateResult.Created, secondSpot.Completion.Result);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(secondSpot.Reply);
        }
    }

    private static async Task<
        IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>>
    > ScanPrefixAsync(IZLinkLocationStore store, string prefix) =>
        Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new ZLinkStoreScanRequest(prefix, null, 100))
            )
            .Value.Items;

    public sealed record LookupRequest(string Text);

    public sealed record LookupReply(string Text);

    public sealed class LookupActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class LookupActorFactory : IZLinkActorFactory<LookupActor>
    {
        public ValueTask<LookupActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new LookupActor(context));
    }

    public sealed class LookupEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<LookupActor>
    {
        private static int _accept = 1;
        private static int _callbacks;
        private static TaskCompletionSource? _firstEntered;
        private static Task? _firstHold;
        private static bool? _secondAccept;

        internal static int CallbackCount => Volatile.Read(ref _callbacks);

        internal static void Reset(bool accept)
        {
            Volatile.Write(ref _accept, accept ? 1 : 0);
            Volatile.Write(ref _callbacks, 0);
            _firstEntered = null;
            _firstHold = null;
            _secondAccept = null;
        }

        internal static void ConfigureSequence(
            TaskCompletionSource firstEntered,
            Task firstHold,
            bool firstAccept,
            bool secondAccept
        )
        {
            Reset(firstAccept);
            _firstEntered = firstEntered;
            _firstHold = firstHold;
            _secondAccept = secondAccept;
        }

        public IZLinkEntrySpotContext Context { get; } = context;

        public async ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            LookupActor actor,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            var call = Interlocked.Increment(ref _callbacks);
            if (call == 1 && _firstHold is { } hold)
            {
                _firstEntered?.TrySetResult();
                await hold.ConfigureAwait(false);
            }
            var accept =
                call > 1 && _secondAccept.HasValue
                    ? _secondAccept.Value
                    : Volatile.Read(ref _accept) != 0;
            var payload = new LookupReply(request.Decode<LookupRequest>().Text);
            return accept
                ? ZLinkActorCreateResponse.Accept(ZLinkMessage.From(payload))
                : ZLinkActorCreateResponse.Reject(ZLinkMessage.From(payload));
        }

        public ValueTask OnJoinedActorAsync(
            LookupActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(
            LookupActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    public sealed class LookupUserSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        private static int _accept = 1;
        private static int _callbacks;
        private static TaskCompletionSource? _firstEntered;
        private static Task? _firstHold;
        private static bool? _secondAccept;
        private static Exception? _throwError;

        internal static int CallbackCount => Volatile.Read(ref _callbacks);

        internal static void Reset(bool accept)
        {
            Volatile.Write(ref _accept, accept ? 1 : 0);
            Volatile.Write(ref _callbacks, 0);
            _firstEntered = null;
            _firstHold = null;
            _secondAccept = null;
            _throwError = null;
        }

        internal static void Configure(bool accept, Task? hold = null, Exception? throwError = null)
        {
            Reset(accept);
            _firstHold = hold;
            _throwError = throwError;
        }

        internal static void ConfigureSequence(
            TaskCompletionSource firstEntered,
            Task firstHold,
            bool firstAccept,
            bool secondAccept
        )
        {
            Reset(firstAccept);
            _firstEntered = firstEntered;
            _firstHold = firstHold;
            _secondAccept = secondAccept;
        }

        public IZLinkSpotContext Context { get; } = context;

        public async ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            var call = Interlocked.Increment(ref _callbacks);
            if (_throwError is { } error)
                throw error;
            if (call == 1 && _firstHold is { } hold)
            {
                _firstEntered?.TrySetResult();
                await hold.ConfigureAwait(false);
            }
            var accept =
                call > 1 && _secondAccept.HasValue
                    ? _secondAccept.Value
                    : Volatile.Read(ref _accept) != 0;
            var payload = new LookupReply(request.Decode<LookupRequest>().Text);
            return accept
                ? ZLinkSpotCreateResponse.Accept(payload)
                : ZLinkSpotCreateResponse.Reject(payload);
        }
    }

    private sealed class TerminalReadCountStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private int _terminalReads;

        internal int TerminalReadCount => Volatile.Read(ref _terminalReads);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (key.Value.StartsWith("creation-terminal\0", StringComparison.Ordinal))
                Interlocked.Increment(ref _terminalReads);
            return inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);
    }

    private sealed class TerminalDisconnectStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private int _disconnected;

        internal Action? OnTerminalStored { get; set; }
        internal ZLinkStoreKey? LastTerminalKey { get; private set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Applied)
            {
                var terminalPut = request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .FirstOrDefault(put =>
                        put.Key.Value.StartsWith("creation-terminal\0", StringComparison.Ordinal)
                    );
                if (terminalPut is not null)
                {
                    LastTerminalKey = terminalPut.Key;
                    if (Interlocked.CompareExchange(ref _disconnected, 1, 0) == 0)
                        OnTerminalStored?.Invoke();
                }
            }
            return result;
        }
    }

    private sealed class TwoNodeHarness : IAsyncDisposable
    {
        internal required ServiceProvider SourceProvider { get; init; }
        internal required ServiceProvider TargetProvider { get; init; }
        internal required ZLinkFrameworkRuntime SourceRuntime { get; init; }
        internal required ZLinkFrameworkRuntime TargetRuntime { get; init; }
        internal required ZLinkLocationRuntime SourceLocations { get; init; }
        internal required ZLinkLocationRuntime TargetLocations { get; init; }
        internal required ZLinkLocationAutoConnectHost SourceAutoConnect { get; init; }
        internal required ZLinkLocationAutoConnectHost TargetAutoConnect { get; init; }
        internal required RoutingId TargetRid { get; init; }
        internal required string SourceEndpoint { get; init; }
        internal required string TargetEndpoint { get; init; }

        internal void DisconnectSourceFromTarget()
        {
            SourceRuntime.GetSpotNodeRuntime(Mesh).Node.DisconnectPeer(TargetEndpoint);
            TargetRuntime.GetSpotNodeRuntime(Mesh).Node.DisconnectPeer(SourceEndpoint);
        }

        internal static async Task<TwoNodeHarness> StartAsync(
            IZLinkLocationStore targetStore,
            IZLinkLocationStore sourceStore
        )
        {
            var suffix = Guid.NewGuid().ToString("N");
            ServiceProvider Build(string ridPrefix, bool server, IZLinkLocationStore store)
            {
                var services = new ServiceCollection();
                services.AddZLinkFramework(options =>
                {
                    options.DisableImplicitHandlerAutoRegistration();
                    options.AddLocationStore(store);
                    var node = options
                        .AddRouteMesh(Mesh)
                        .Listen("tcp://127.0.0.1:0")
                        .SetRoutingIdPrefix(ridPrefix)
                        .SetSpotLimit(100);
                    if (server)
                    {
                        node.Objects()
                            .Server()
                            .AddEntrySpot<LookupEntrySpot>()
                            .AddActorFactory<LookupActor, LookupActorFactory>(
                                ActorType,
                                factory => factory.DisableRelocation()
                            )
                            .AddSpotFactory<LookupUserSpot>(
                                SpotType,
                                factory => factory.StableTypeLimit(100).DisableRelocation()
                            );
                    }
                    else
                    {
                        node.Objects().Client();
                    }
                });
                return services.BuildServiceProvider();
            }

            var targetProvider = Build($"lookup-target-{suffix}", true, targetStore);
            var sourceProvider = Build($"lookup-source-{suffix}", false, sourceStore);
            var target = targetProvider.GetRequiredService<ZLinkFrameworkRuntime>();
            var source = sourceProvider.GetRequiredService<ZLinkFrameworkRuntime>();
            var targetLocations = targetProvider.GetRequiredService<ZLinkLocationRuntime>();
            var sourceLocations = sourceProvider.GetRequiredService<ZLinkLocationRuntime>();
            var targetAutoConnect =
                targetProvider.GetRequiredService<ZLinkLocationAutoConnectHost>();
            var sourceAutoConnect =
                sourceProvider.GetRequiredService<ZLinkLocationAutoConnectHost>();
            var targetRid = target.PrepareLocationNodeRoutingId();
            var sourceRid = source.PrepareLocationNodeRoutingId();
            await targetLocations.StartAsync(targetRid, CancellationToken.None);
            await sourceLocations.StartAsync(sourceRid, CancellationToken.None);
            await target.StartAsync(CancellationToken.None);
            await source.StartAsync(CancellationToken.None);
            await targetAutoConnect.StartAsync(
                await target.GetStartedStateForRoutingAsync(CancellationToken.None),
                CancellationToken.None
            );
            await sourceAutoConnect.StartAsync(
                await source.GetStartedStateForRoutingAsync(CancellationToken.None),
                CancellationToken.None
            );
            var sourceEndpoint = Assert.IsType<string>(
                source.GetSpotNodeRuntime(Mesh).Node.MeshStatus().LocalEndpoint
            );
            var targetEndpoint = Assert.IsType<string>(
                target.GetSpotNodeRuntime(Mesh).Node.MeshStatus().LocalEndpoint
            );
            targetRid = target.GetSpotNodeRuntime(Mesh).Node.RoutingId;
            sourceRid = source.GetSpotNodeRuntime(Mesh).Node.RoutingId;
            target.GetSpotNodeRuntime(Mesh).Node.ConnectPeer(sourceRid, sourceEndpoint);
            using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (
                source.GetSpotNodeRuntime(Mesh).Node.MeshStatus().AdmittedPeerCount < 1
                || target.GetSpotNodeRuntime(Mesh).Node.MeshStatus().AdmittedPeerCount < 1
            )
                await Task.Delay(10, wait.Token);
            var repository = new ZLinkProviderLocationRepository(targetStore);
            while (
                !(
                    await repository.ListMeshNodesAsync(Mesh, new ZLinkPageRequest(100), wait.Token)
                ).Items.Any(item =>
                    item.Rid == targetRid && item.State == ZLinkFrameworkRuntimeState.Serving
                )
            )
                await Task.Delay(10, wait.Token);
            return new TwoNodeHarness
            {
                SourceProvider = sourceProvider,
                TargetProvider = targetProvider,
                SourceRuntime = source,
                TargetRuntime = target,
                SourceLocations = sourceLocations,
                TargetLocations = targetLocations,
                SourceAutoConnect = sourceAutoConnect,
                TargetAutoConnect = targetAutoConnect,
                TargetRid = targetRid,
                SourceEndpoint = sourceEndpoint,
                TargetEndpoint = targetEndpoint,
            };
        }

        public async ValueTask DisposeAsync()
        {
            await SourceAutoConnect.StopAsync(CancellationToken.None);
            await SourceRuntime.StopAsync(CancellationToken.None);
            await SourceLocations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(
                CancellationToken.None
            );
            await SourceLocations.StopAsync(CancellationToken.None);
            await TargetAutoConnect.StopAsync(CancellationToken.None);
            await TargetRuntime.StopAsync(CancellationToken.None);
            await TargetLocations.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(
                CancellationToken.None
            );
            await TargetLocations.StopAsync(CancellationToken.None);
            await SourceProvider.DisposeAsync();
            await TargetProvider.DisposeAsync();
        }
    }
}
