using System.Collections.Concurrent;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SpotRouteSingleFlightTests
{
    private const string OwnerA = "owner-a";
    private const string OwnerB = "owner-b";
    private static readonly TimeSpan LeaseTtl = TimeSpan.FromMinutes(5);

    [Fact]
    public async Task Expired_Concurrent_Spot_Resolutions_Coalesce_Into_Single_Store_Read()
    {
        var fixture = await CreateFixtureAsync();
        var spot = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-1");
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spot);
        var key = new ZLinkSpotLocationKey(spot.SpotId);

        // Prime cache.
        var initial = await fixture.Resolvers.ResolveSpotRowAsync(key);
        Assert.NotNull(initial);
        Assert.Equal(1, fixture.Store.AuthorityReadCount);

        // Expire route cache.
        fixture.Time.Advance(TimeSpan.FromSeconds(16));

        var gate = fixture.Store.EnqueueGate();
        var callers = Enumerable
            .Range(0, 8)
            .Select(_ => fixture.Resolvers.ResolveSpotRowAsync(key).AsTask())
            .ToArray();

        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        // Let other callers enter the lane and join the in-flight read.
        await WaitForLaneDrainAsync(fixture.Resolvers);
        gate.Release.TrySetResult();

        var results = await Task.WhenAll(callers);
        Assert.All(results, row => Assert.Equal(OwnerA, row?.OwnerId));
        Assert.Equal(2, fixture.Store.AuthorityReadCount);
    }

    [Fact]
    public async Task Same_StoreVersion_External_Observation_Does_Not_Evict_Or_Split_InFlight_Read()
    {
        var fixture = await CreateFixtureAsync();
        var spot = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-same-ver");
        var published = Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spot)
        );
        var key = new ZLinkSpotLocationKey(spot.SpotId);
        var authorityKey = ZLinkAuthorityKeyCodec.EncodeSpot(spot.SpotId);

        Assert.NotNull(await fixture.Resolvers.ResolveSpotRowAsync(key));
        Assert.Equal(1, fixture.Store.AuthorityReadCount);

        // Observing the same StoreVersion while cached must not evict.
        await fixture.Resolvers.ObserveAuthorityAsync(authorityKey, published.StoreVersion);
        Assert.NotNull(await fixture.Resolvers.ResolveSpotRowAsync(key));
        Assert.Equal(1, fixture.Store.AuthorityReadCount);

        // Expire and start a shared read; observing the same StoreVersion mid-flight must not split it.
        fixture.Time.Advance(TimeSpan.FromSeconds(16));
        var gate = fixture.Store.EnqueueGate();
        var first = fixture.Resolvers.ResolveSpotRowAsync(key).AsTask();
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await fixture.Resolvers.ObserveAuthorityAsync(authorityKey, published.StoreVersion);
        var second = fixture.Resolvers.ResolveSpotRowAsync(key).AsTask();
        await WaitForLaneDrainAsync(fixture.Resolvers);
        gate.Release.TrySetResult();

        var results = await Task.WhenAll(first, second);
        Assert.All(results, row => Assert.Equal(OwnerA, row?.OwnerId));
        Assert.Equal(2, fixture.Store.AuthorityReadCount);
    }

    [Fact]
    public async Task Invalidation_Detaches_InFlight_Read_And_Prevents_Stale_Cache_Population()
    {
        var fixture = await CreateFixtureAsync();
        var spotA = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-inv");
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spotA);
        var key = new ZLinkSpotLocationKey(spotA.SpotId);

        var gateOld = fixture.Store.EnqueueGate(pauseAfterRead: true);
        var oldCall = fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await gateOld.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Update authority to OwnerB and invalidate while old read is paused.
        var spotB = InMemoryLocationStoreTests.Spot(OwnerB, spotA.SpotId) with
        {
            OwnerNodeRid = RoutingId.From("node-b"),
            SpotGeneration = 2,
        };
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spotB, replace: true);
        await fixture.Resolvers.InvalidateSpotRouteAsync(key);

        // A new lookup after invalidation must NOT join the old read.
        var newCall = await fixture.Resolvers.ResolveSpotRowAsync(key);
        Assert.Equal(OwnerB, newCall?.OwnerId);
        Assert.Equal(2, fixture.Store.AuthorityReadCount);

        // Completing the old read must NOT overwrite the newer cached OwnerB route.
        gateOld.Release.TrySetResult();
        await oldCall;

        var cachedAfter = await fixture.Resolvers.ResolveSpotRowAsync(key);
        Assert.Equal(OwnerB, cachedAfter?.OwnerId);
        Assert.Equal(2, fixture.Store.AuthorityReadCount);
    }

    [Fact]
    public async Task Late_Older_Version_Read_Does_Not_Overwrite_Newer_Cached_Route()
    {
        var fixture = await CreateFixtureAsync();
        var spotA = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-ver-race");
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spotA);
        var key = new ZLinkSpotLocationKey(spotA.SpotId);

        // Read A captures version 1 and pauses before observing/caching.
        var gateA = fixture.Store.EnqueueGate(pauseAfterRead: true);
        var callA = fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await gateA.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Publish version 2 and externally observe version 2.
        var spotB = InMemoryLocationStoreTests.Spot(OwnerB, spotA.SpotId) with
        {
            OwnerNodeRid = RoutingId.From("node-b"),
            SpotGeneration = 2,
        };
        var snapB = Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spotB, replace: true)
        );
        await fixture.Resolvers.ObserveAuthorityAsync(
            ZLinkAuthorityKeyCodec.EncodeSpot(spotA.SpotId),
            snapB.StoreVersion
        );

        // Read B runs and caches version 2.
        var callB = await fixture.Resolvers.ResolveSpotRowAsync(key);
        Assert.Equal(OwnerB, callB?.OwnerId);

        // Now late Read A finishes with opaque v1 != cached v2: it must not overwrite the cache
        // with OwnerA, and opaque version mismatch evicts the cache so follow-up reads OwnerB cleanly.
        gateA.Release.TrySetResult();
        await callA;

        var followUp = await fixture.Resolvers.ResolveSpotRowAsync(key);
        Assert.Equal(OwnerB, followUp?.OwnerId);
        Assert.Equal(3, fixture.Store.AuthorityReadCount);
    }

    [Fact]
    public async Task Joiner_Receiving_Missing_ReReads_After_Join_And_Finds_Newly_Created_Spot()
    {
        var fixture = await CreateFixtureAsync();
        var spot = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-create-race");
        var key = new ZLinkSpotLocationKey(spot.SpotId);

        // Read A starts before the Spot exists, reads Missing, and pauses.
        var gateA = fixture.Store.EnqueueGate(pauseAfterRead: true);
        var callA = fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await gateA.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Spot is created in the Store while Read A is in-flight.
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spot);

        // Callers B1 and B2 arrive after Spot creation and join Read A.
        var callB1 = fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        var callB2 = fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await WaitForLaneDrainAsync(fixture.Resolvers);

        // Release Read A (returns Missing).
        gateA.Release.TrySetResult();

        var resA = await callA;
        var resB1 = await callB1;
        var resB2 = await callB2;

        // Initiator A receives Missing; joiners B1 and B2 re-read and find Ready.
        Assert.Null(resA.Row);
        Assert.Equal(ZLinkLocationResolutionKind.Missing, resA.Kind);
        Assert.Equal(OwnerA, resB1.Row?.OwnerId);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, resB1.Kind);
        Assert.Equal(OwnerA, resB2.Row?.OwnerId);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, resB2.Kind);
        Assert.Equal(2, fixture.Store.AuthorityReadCount);
    }

    [Fact]
    public async Task Joiner_Receiving_Closing_ReReads_After_Join()
    {
        var fixture = await CreateFixtureAsync();
        var spotA = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-closing-race");
        var snapA = Assert.IsType<ZLinkAuthoritySnapshot>(
            await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spotA)
        );
        // Transition to Closing.
        Assert.True(
            ZLinkUserSpotAuthorityPayloadCodec.TryDecode(snapA.Payload.Span, out var decodedA)
        );
        var closingPayload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            decodedA with
            {
                State = ZLinkUserSpotAuthorityState.Closing,
            }
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await fixture.Inner.CompareExchangeAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotA.SpotId),
                snapA.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    closingPayload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );

        var key = new ZLinkSpotLocationKey(spotA.SpotId);
        var gateA = fixture.Store.EnqueueGate(pauseAfterRead: true);
        var callA = fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await gateA.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Recreate spot as Ready on OwnerB while Read A (Closing) is paused.
        var spotB = InMemoryLocationStoreTests.Spot(OwnerB, spotA.SpotId) with
        {
            OwnerNodeRid = RoutingId.From("node-b"),
            SpotGeneration = 2,
        };
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spotB, replace: true);

        var callB = fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await WaitForLaneDrainAsync(fixture.Resolvers);
        gateA.Release.TrySetResult();

        var resA = await callA;
        var resB = await callB;

        Assert.Equal(ZLinkLocationResolutionKind.Closing, resA.Kind);
        Assert.Equal(ZLinkLocationResolutionKind.Ready, resB.Kind);
        Assert.Equal(OwnerB, resB.Row?.OwnerId);
        Assert.Equal(2, fixture.Store.AuthorityReadCount);
    }

    [Fact]
    public async Task Initiator_Cancellation_Does_Not_Cancel_Shared_Read_For_Joiner()
    {
        var fixture = await CreateFixtureAsync();
        var spot = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-cancel");
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spot);
        var key = new ZLinkSpotLocationKey(spot.SpotId);

        var gate = fixture.Store.EnqueueGate();
        using var ctsA = new CancellationTokenSource();
        var callA = fixture.Resolvers.ResolveSpotRowAsync(key, ctsA.Token).AsTask();
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var callB = fixture.Resolvers.ResolveSpotRowAsync(key).AsTask();
        await WaitForLaneDrainAsync(fixture.Resolvers);

        // Cancel initiator A; shared read must stay alive for joiner B.
        ctsA.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => callA);

        gate.Release.TrySetResult();
        var resB = await callB;
        Assert.Equal(OwnerA, resB?.OwnerId);
        Assert.Equal(1, fixture.Store.AuthorityReadCount);
    }

    [Fact]
    public async Task Zero_RouteCacheMaxAge_Does_Not_Coalesce_Concurrent_Reads()
    {
        var fixture = await CreateFixtureAsync(
            new ZLinkLocationOptions
            {
                PollingInterval = TimeSpan.Zero,
                RouteCacheMaxAge = TimeSpan.Zero,
            }
        );
        var spot = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-zero-age");
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spot);
        var key = new ZLinkSpotLocationKey(spot.SpotId);

        var gate1 = fixture.Store.EnqueueGate();
        var gate2 = fixture.Store.EnqueueGate();
        var call1 = fixture.Resolvers.ResolveSpotRowAsync(key).AsTask();
        await gate1.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var call2 = fixture.Resolvers.ResolveSpotRowAsync(key).AsTask();
        await gate2.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        gate1.Release.TrySetResult();
        gate2.Release.TrySetResult();
        await Task.WhenAll(call1, call2);
        Assert.Equal(2, fixture.Store.AuthorityReadCount);
    }

    [Fact]
    public async Task Shared_Communication_Failure_Falls_Back_To_Aged_Cache_For_All_Waiters()
    {
        var fixture = await CreateFixtureAsync();
        var spot = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-fail-fallback");
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spot);
        var key = new ZLinkSpotLocationKey(spot.SpotId);

        Assert.NotNull(await fixture.Resolvers.ResolveSpotRowAsync(key));
        fixture.Time.Advance(TimeSpan.FromSeconds(16));

        var gate = fixture.Store.EnqueueGate(
            failWith: new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "simulated transient store outage"
            )
        );
        var call1 = fixture.Resolvers.ResolveSpotRowAsync(key).AsTask();
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var call2 = fixture.Resolvers.ResolveSpotRowAsync(key).AsTask();
        await WaitForLaneDrainAsync(fixture.Resolvers);
        gate.Release.TrySetResult();

        var results = await Task.WhenAll(call1, call2);
        Assert.All(results, row => Assert.Equal(OwnerA, row?.OwnerId));
        Assert.Equal(2, fixture.Store.AuthorityReadCount);
    }

    private static ValueTask WaitForLaneDrainAsync(ZLinkStoreLocationResolvers resolvers) =>
        resolvers.Lane.RunAsync(static () => { });

    [Fact]
    public async Task Expired_InFlight_Read_Is_Not_Joined_After_RouteCacheMaxAge()
    {
        var fixture = await CreateFixtureAsync();
        var spotA = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-age-join");
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spotA);
        var key = new ZLinkSpotLocationKey(spotA.SpotId);

        var gate = fixture.Store.EnqueueGate(pauseAfterRead: true);
        var callB = fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Publish owner-b and advance past RouteCacheMaxAge while B is still in flight.
        var spotB = InMemoryLocationStoreTests.Spot(OwnerB, spotA.SpotId) with
        {
            OwnerNodeRid = RoutingId.From("node-b"),
            SpotGeneration = 2,
        };
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spotB, replace: true);
        fixture.Time.Advance(TimeSpan.FromSeconds(15));

        // A must not join B because B is older than RouteCacheMaxAge; A reads owner-b directly.
        var resA = await fixture
            .Resolvers.ResolveSpotRowWithStatusAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(ZLinkLocationResolutionKind.Ready, resA.Kind);
        Assert.Equal(OwnerB, resA.Row?.OwnerId);
        Assert.Equal(2, fixture.Store.AuthorityReadCount);

        gate.Release.TrySetResult();
        await callB.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Cached_Route_Age_Is_Measured_From_Read_Start_Not_Read_End()
    {
        var fixture = await CreateFixtureAsync();
        var spotA = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-age-start");
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spotA);
        var key = new ZLinkSpotLocationKey(spotA.SpotId);

        var gate = fixture.Store.EnqueueGate(pauseAfterRead: true);
        var call1 = fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask();
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Read takes 10s before completing; RouteCacheMaxAge is 15s from read start.
        fixture.Time.Advance(TimeSpan.FromSeconds(10));
        gate.Release.TrySetResult();
        var r1 = await call1.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(OwnerA, r1.Row?.OwnerId);
        Assert.Equal(1, fixture.Store.AuthorityReadCount);

        // At t = 14s from start (4s after end): still fresh cache hit.
        fixture.Time.Advance(TimeSpan.FromSeconds(4));
        var r2 = await fixture.Resolvers.ResolveSpotRowAsync(key);
        Assert.Equal(OwnerA, r2?.OwnerId);
        Assert.Equal(1, fixture.Store.AuthorityReadCount);

        // At t = 15s from start (5s after end): expired, must re-read from Store.
        fixture.Time.Advance(TimeSpan.FromSeconds(1));
        var r3 = await fixture.Resolvers.ResolveSpotRowAsync(key);
        Assert.Equal(OwnerA, r3?.OwnerId);
        Assert.Equal(2, fixture.Store.AuthorityReadCount);
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("creating")]
    [InlineData("closing")]
    public async Task Concurrent_NonReady_Spot_Resolutions_Bound_Store_Reads_And_Do_Not_Cache(
        string state
    )
    {
        var fixture = await CreateFixtureAsync();
        var spot = InMemoryLocationStoreTests.Spot(OwnerA, $"spot-sf-nonready-{state}");
        var key = new ZLinkSpotLocationKey(spot.SpotId);

        if (state is "creating" or "closing")
        {
            var snap = Assert.IsType<ZLinkAuthoritySnapshot>(
                await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spot)
            );
            Assert.True(
                ZLinkUserSpotAuthorityPayloadCodec.TryDecode(snap.Payload.Span, out var decoded)
            );
            var targetState =
                state == "creating"
                    ? ZLinkUserSpotAuthorityState.Creating
                    : ZLinkUserSpotAuthorityState.Closing;
            var mutatedPayload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
                decoded with { State = targetState }
            );
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await fixture.Inner.CompareExchangeAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spot.SpotId),
                    snap.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        mutatedPayload,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                )
            );
        }

        var gate1 = fixture.Store.EnqueueGate();
        var gate2 = fixture.Store.EnqueueGate();
        var callers = Enumerable
            .Range(0, 8)
            .Select(_ => fixture.Resolvers.ResolveSpotRowWithStatusAsync(key).AsTask())
            .ToArray();

        await gate1.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await fixture.ResolverTime.WaitForTimestampCallsAsync(8).WaitAsync(TimeSpan.FromSeconds(5));
        await WaitForLaneDrainAsync(fixture.Resolvers);
        gate1.Release.TrySetResult();

        await gate2.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        // Wait until all 7 remaining joiners have entered BeginOrJoinSpotReadAsync for read #2
        // (8 timestamp calls from read #1 + 7 timestamp calls from read #2 = 15).
        await fixture.ResolverTime.WaitForTimestampCallsAsync(15).WaitAsync(TimeSpan.FromSeconds(5));
        await WaitForLaneDrainAsync(fixture.Resolvers);
        gate2.Release.TrySetResult();

        var results = await Task.WhenAll(callers).WaitAsync(TimeSpan.FromSeconds(5));
        var expectedKind =
            state == "closing"
                ? ZLinkLocationResolutionKind.Closing
                : ZLinkLocationResolutionKind.Missing;
        Assert.All(results, res => Assert.Equal(expectedKind, res.Kind));
        Assert.Equal(2, fixture.Store.AuthorityReadCount);

        // Non-Ready results must not populate cache.
        var followUp = await fixture
            .Resolvers.ResolveSpotRowWithStatusAsync(key)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(expectedKind, followUp.Kind);
        Assert.Equal(3, fixture.Store.AuthorityReadCount);
    }

    [Fact]
    public async Task Joiner_Cancellation_Does_Not_Affect_Initiator_Or_Other_Joiners()
    {
        var fixture = await CreateFixtureAsync();
        var spot = InMemoryLocationStoreTests.Spot(OwnerA, "spot-sf-joiner-cancel");
        await AuthorityLocationTestFixture.PublishSpotAsync(fixture.Inner, spot);
        var key = new ZLinkSpotLocationKey(spot.SpotId);

        var gate = fixture.Store.EnqueueGate();
        var callA = fixture.Resolvers.ResolveSpotRowAsync(key).AsTask();
        await gate.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        using var ctsB = new CancellationTokenSource();
        var callB = fixture.Resolvers.ResolveSpotRowAsync(key, ctsB.Token).AsTask();
        var callC = fixture.Resolvers.ResolveSpotRowAsync(key).AsTask();
        await WaitForLaneDrainAsync(fixture.Resolvers);

        ctsB.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => callB);

        gate.Release.TrySetResult();
        var resA = await callA;
        var resC = await callC;
        Assert.Equal(OwnerA, resA?.OwnerId);
        Assert.Equal(OwnerA, resC?.OwnerId);
        Assert.Equal(1, fixture.Store.AuthorityReadCount);
    }

    private static async Task<Fixture> CreateFixtureAsync(ZLinkLocationOptions? options = null)
    {
        var time = new ManualTimeProvider();
        var resolverTime = new ObservingTimeProvider(time);
        var inner = new ZLinkInMemoryLocationRepository(time);
        await inner.ClaimLiveOwnerAsync(OwnerA, LeaseTtl);
        await inner.ClaimLiveOwnerAsync(OwnerB, LeaseTtl);
        var store = new GatedAuthorityStore(inner);
        var effectiveOptions =
            options ?? new ZLinkLocationOptions { PollingInterval = TimeSpan.Zero };
        var tracker = new ZLinkOwnerLeaseTracker(store, effectiveOptions, time);
        var resolvers = new ZLinkStoreLocationResolvers(
            store,
            tracker,
            options: effectiveOptions,
            timeProvider: resolverTime
        );
        return new Fixture(inner, store, resolvers, time, resolverTime);
    }

    private sealed record Fixture(
        ZLinkInMemoryLocationRepository Inner,
        GatedAuthorityStore Store,
        ZLinkStoreLocationResolvers Resolvers,
        ManualTimeProvider Time,
        ObservingTimeProvider ResolverTime
    );

    private sealed class ObservingTimeProvider(TimeProvider inner) : TimeProvider
    {
        private readonly object _gate = new();
        private int _timestampCalls;
        private readonly List<(int Target, TaskCompletionSource Signal)> _waiters = [];

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override long TimestampFrequency => inner.TimestampFrequency;

        public override long GetTimestamp()
        {
            var value = inner.GetTimestamp();
            List<TaskCompletionSource>? toSignal = null;
            lock (_gate)
            {
                _timestampCalls++;
                for (var i = _waiters.Count - 1; i >= 0; i--)
                {
                    if (_timestampCalls >= _waiters[i].Target)
                    {
                        toSignal ??= [];
                        toSignal.Add(_waiters[i].Signal);
                        _waiters.RemoveAt(i);
                    }
                }
            }
            if (toSignal is not null)
            {
                foreach (var signal in toSignal)
                    signal.TrySetResult();
            }
            return value;
        }

        internal Task WaitForTimestampCallsAsync(int target)
        {
            lock (_gate)
            {
                if (_timestampCalls >= target)
                    return Task.CompletedTask;
                var tcs = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _waiters.Add((target, tcs));
                return tcs.Task;
            }
        }
    }

    private sealed class ReadGate(bool pauseAfterRead, Exception? failWith)
    {
        internal bool PauseAfterRead { get; } = pauseAfterRead;
        internal Exception? FailWith { get; } = failWith;
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class GatedAuthorityStore(ZLinkInMemoryLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private readonly ConcurrentQueue<ReadGate> _gates = new();
        private int _authorityReadCount;

        internal int AuthorityReadCount => Volatile.Read(ref _authorityReadCount);

        internal ReadGate EnqueueGate(bool pauseAfterRead = false, Exception? failWith = null)
        {
            var gate = new ReadGate(pauseAfterRead, failWith);
            _gates.Enqueue(gate);
            return gate;
        }

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override async ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _authorityReadCount);
            if (!_gates.TryDequeue(out var gate))
                return await inner.ReadAuthorityAsync(key, cancellationToken);

            if (gate.PauseAfterRead)
            {
                var result = await inner.ReadAuthorityAsync(key, cancellationToken);
                gate.Entered.TrySetResult();
                await gate.Release.Task.WaitAsync(cancellationToken);
                if (gate.FailWith is not null)
                    throw gate.FailWith;
                return result;
            }

            gate.Entered.TrySetResult();
            await gate.Release.Task.WaitAsync(cancellationToken);
            if (gate.FailWith is not null)
                throw gate.FailWith;
            return await inner.ReadAuthorityAsync(key, cancellationToken);
        }
    }
}
