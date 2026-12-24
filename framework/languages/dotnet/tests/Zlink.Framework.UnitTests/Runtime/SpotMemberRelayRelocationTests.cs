using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Command 31 also carries the ingress that a source held for a member Actor of its SpotWide User
/// Spot (relocation flow §4.4). The .NET source follows that ingress after the commit instead, so
/// these tests take the record the source holds and relay it as another source does.
/// </summary>
public sealed class SpotMemberRelayRelocationTests
{
    private const string Mesh = RelocationBehaviorHost.MeshName;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    public enum LostCommit
    {
        RefusedRecord,
        SourcePreserved,
    }

    [Fact]
    public async Task Relayed_member_request_runs_behind_its_saved_work_and_replies_to_its_caller()
    {
        await using var move = new MemberMove("target");
        await move.StartAsync();
        await move.Transport.PrepareCallStarted.Task.WaitAsync(Limit);
        var saved = move.Request("saved");
        move.SavedMemberWork = await move.HeldRecordAsync(keepAtSource: false);
        move.Transport.ReleasePrepareCall.SetResult();

        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        var relayed = move.Request("prefix");
        await move.Transport.SendBoundaryRecordBeforeCutoverAsync(
            await move.HeldRecordAsync(keepAtSource: false)
        );
        move.Transport.ReleaseCutoverSend.SetResult();

        Assert.Null(await move.Transport.TargetCutoverFailure.Task.WaitAsync(Limit));
        Assert.Equal("saved", (await saved.WaitAsync(Limit)).Marker);
        Assert.Equal("prefix", (await relayed.WaitAsync(Limit)).Marker);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, await move.OutcomeAsync());
        Assert.Equal(["saved", "prefix"], move.Trace.DeliveredMarkers);
        var rows = await move.ReplyRowsAsync();
        Assert.Equal(2, rows.Count);
        Assert.All(
            rows,
            row => Assert.Equal(move.Caller.LocalNodeRid.ToHex(), row.Entry.Source.NodeRid)
        );
    }

    [Theory]
    [InlineData(LostCommit.RefusedRecord)]
    [InlineData(LostCommit.SourcePreserved)]
    public async Task Relayed_member_request_leaves_no_reply_row_without_a_commit(LostCommit lost)
    {
        await using var move = new MemberMove("source");
        await move.StartAsync();
        move.Transport.ReleasePrepareCall.SetResult();
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        var request = move.Request("prefix");
        var record = await move.HeldRecordAsync(keepAtSource: true);
        if (lost == LostCommit.RefusedRecord)
            await move.Transport.SendBoundaryRecordBeforeCutoverAsync(
                record,
                SpotPublishRelocationTests.Unreplayable(
                    SpotPublishRelocationTests.UnreplayableRecord.SendReady
                )
            );
        else
        {
            await move.Transport.SendBoundaryRecordBeforeCutoverAsync(record);
            await move.PreserveSourceAsync();
        }
        move.Transport.ReleaseCutoverSend.SetResult();

        Assert.NotNull(await move.Transport.TargetCutoverFailure.Task.WaitAsync(Limit));
        Assert.Empty(await move.ReplyRowsAsync());
        Assert.Empty(move.Trace.DeliveredMarkers);
        Assert.False(request.IsCompleted);

        move.SourceClock.Advance(MemberMove.Deadline);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, await move.OutcomeAsync());
        Assert.Equal("prefix", (await request.WaitAsync(Limit)).Marker);
        Assert.Equal(["prefix"], move.Trace.DeliveredMarkers);
        Assert.Empty(await move.ReplyRowsAsync());
    }

    [Fact]
    public async Task Source_completes_a_committed_move_that_it_reads_after_the_deadline()
    {
        await using var move = new MemberMove("target");
        await move.StartAsync();
        move.Transport.ReleasePrepareCall.SetResult();
        await move.Transport.CutoverSendStarted.Task.WaitAsync(Limit);
        var request = move.Request("prefix");
        await move.HeldRecordAsync(keepAtSource: true);
        var answers = 0;
        var refused = 0;
        move.SourceStore.Intercept = (call, invoke) =>
        {
            if (!call.IsRead || Volatile.Read(ref answers) != 0)
                return invoke();
            Interlocked.Increment(ref refused);
            return SpotRelocationSettlementTests.Fail<ZLinkAuthorityReadResult>();
        };
        move.Transport.ReleaseCutoverSend.SetResult();
        Assert.Null(await move.Transport.TargetCutoverFailure.Task.WaitAsync(Limit));
        move.SourceClock.Advance(MemberMove.Deadline);
        var before = Volatile.Read(ref refused);
        await SpotRelocationSettlementTests.WaitAsync(() =>
            Volatile.Read(ref refused) >= before + 2
        );
        Volatile.Write(ref answers, 1);

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, await move.OutcomeAsync());
        Assert.Equal("prefix", (await request.WaitAsync(Limit)).Marker);
        Assert.Equal(["prefix"], move.Trace.DeliveredMarkers);
        // Only the closing callback of the Spot has the deadline of the move.
        Assert.All(
            move.SourceErrors,
            static error =>
                Assert.True(ZLinkSpotClosingInvocation.IsDeadlineExceeded(error), $"{error}")
        );
    }

    /// <summary>One relocation of a SpotWide User Spot with one member Actor.</summary>
    private sealed class MemberMove(string runsOn) : IAsyncDisposable
    {
        private readonly string _spotId = $"member-relay-{Guid.NewGuid():N}";
        private readonly string _actorId = $"member-{Guid.NewGuid():N}";
        private readonly ZLinkInMemoryProviderLocationStore _store = new();
        private readonly SynchronizedRelocationStore _roots = new();
        private RelocationBehaviorHost? _source;
        private RelocationBehaviorHost? _target;
        private RelocationBehaviorHost? _caller;
        private Task<ZLinkFrameworkRelocationResult>? _relocation;

        internal static readonly TimeSpan Deadline = TimeSpan.FromSeconds(60);

        internal SpotRelocationSettlementTests.AdvancingClock SourceClock { get; } = new();
        internal SpotRelocationSettlementTests.AuthorityStoreProxy SourceStore { get; } =
            SpotRelocationSettlementTests.AuthorityStoreProxy.Create();
        internal ConcurrentQueue<Exception> SourceErrors { get; } = new();
        internal RelocationBehaviorTrace Trace { get; } = new() { ExpectedDeliveryNode = runsOn };
        internal CanonicalRelocationTransportProbe Transport { get; private set; } = null!;
        internal ZLinkServiceWireCodec.FrozenRecord? SavedMemberWork { get; set; }
        internal RelocationBehaviorHost Caller => _caller!;

        internal async Task StartAsync()
        {
            Trace.ReleaseJoinHandler.SetResult();
            Trace.ReleaseTargetLifecycle.SetResult();
            Trace.ReleaseSourceLeave.SetResult();
            Transport = new(Trace, holdTargetReady: true)
            {
                AdditionalSavedWork = _ =>
                    SavedMemberWork is { } record ? [(MemberParticipantId(), record)] : [],
            };
            Transport.ReleaseTargetReadySend.SetResult();
            _source = await StartHostAsync("source", spot: true);
            await _source
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(_spotId, RelocationBehaviorHost.SpotType)
                .InMesh(Mesh)
                .Request(ZLinkMessage.Empty)
                .Timeout(Limit)
                .Async();
            Assert.IsType<ZLinkActorCreateResult.Created>(
                await _source
                    .Services.GetRequiredService<IZLinkActorManager>()
                    .GetOrCreate(_actorId, RelocationBehaviorHost.ActorType)
                    .InMesh(Mesh)
                    .Request(new BehaviorCreate(7))
                    .Timeout(Limit)
                    .Async()
            );
            await _source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(_actorId, new BeginBehaviorJoin(_spotId))
                .Timeout(Limit)
                .Async<BehaviorAck>();
            await Trace.WaitAsync("publicJoinCompleted");

            _source.Runtime.ErrorSink.UnhandledCallbackException += SourceErrors.Enqueue;
            _target = await StartHostAsync("target", spot: true);
            _caller = await StartHostAsync("caller", spot: false);
            await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(
                _source,
                _target
            );
            await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(
                _source,
                _caller
            );
            await RelocationBehaviorConformanceTests.WaitForRelocationPeerPairAsync(
                _target,
                _caller
            );
            _relocation = _source
                .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = Deadline,
                    }
                )
                .AsTask();
        }

        internal Task<BehaviorAck> Request(string marker) =>
            Caller
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(_actorId, new BehaviorWork(marker))
                .Timeout(Limit)
                .Async<BehaviorAck>()
                .AsTask();

        // The record of the one request that the sealed source holds for the member Actor.
        internal async Task<ZLinkServiceWireCodec.FrozenRecord> HeldRecordAsync(bool keepAtSource)
        {
            Assert.True(_source!.Runtime.TryGetActorState(_actorId, out var state));
            var handoff = state.Handoff;
            var started = System.Diagnostics.Stopwatch.StartNew();
            while (true)
            {
                var held = await handoff._lane.RunAsync(() =>
                {
                    var frames = handoff._frames.Concat(handoff._sourceHoldFrames).ToArray();
                    if (frames.Length != 0 && !keepAtSource)
                    {
                        handoff._frames.Clear();
                        handoff._sourceHoldFrames.Clear();
                    }
                    return frames;
                });
                if (held.Length != 0)
                {
                    var frame = Assert.Single(held);
                    return ZLinkCanonicalActorAcceptedJournal.Encode(
                        new ZLinkActorAcceptedRecord(frame, frame.RequestSource!.Value),
                        state.NativeActorRef!.Value
                    );
                }
                Assert.True(started.Elapsed < Limit, "The source did not hold the member request.");
                await Task.Delay(10);
            }
        }

        // The write that the source itself makes when its Restore deadline passes.
        internal async Task PreserveSourceAsync()
        {
            var repository = new ZLinkProviderLocationRepository(_store);
            var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(_spotId);
            var current = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(key))
                .Snapshot;
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await repository.CompareExchangeAuthorityAsync(
                    key,
                    current.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        current.Payload,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                    {
                        Relocation = current.Relocation! with
                        {
                            Phase = Pb.RelocationPhase.Aborted,
                        },
                    }
                )
            );
        }

        internal async Task<ZLinkFrameworkRelocationOutcome> OutcomeAsync() =>
            (await _relocation!.WaitAsync(Limit)).Outcome;

        internal async Task<IReadOnlyList<ZLinkRelocationReplyRow>> ReplyRowsAsync() =>
            (
                await RelocationCompletionStoreTests.ReadStoredReplyRowsAsync(
                    _store,
                    Transport.RelocationId,
                    default
                )
            ).ToArray();

        public async ValueTask DisposeAsync()
        {
            Transport?.ReleasePrepareCall.TrySetResult();
            Transport?.ReleaseCutoverSend.TrySetResult();
            if (_relocation is { IsCompleted: false })
                await _source!
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .ShutdownAsync(TimeSpan.FromMilliseconds(100));
            if (_relocation is not null)
                await ((Task)_relocation.WaitAsync(Limit)).ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                        | ConfigureAwaitOptions.ContinueOnCapturedContext
                );
            foreach (var host in new[] { _caller, _target, _source })
                if (host is not null)
                    await host.DisposeAsync();
        }

        // Participant ids follow the byte order of the authority keys (§4.2).
        private ulong MemberParticipantId() =>
            string.CompareOrdinal(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(_actorId).Value,
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(_spotId).Value
            ) < 0
                ? 1UL
                : 2UL;

        private Task<RelocationBehaviorHost> StartHostAsync(string node, bool spot) =>
            RelocationBehaviorHost.StartAsync(
                node,
                Trace,
                _store,
                _roots,
                registerTargetSpot: spot,
                timeProvider: node == "source" ? SourceClock : null,
                locationTimeProvider: node == "source" ? TimeProvider.System : null,
                canonicalTransportProbe: Transport,
                relocateSpots: true,
                beforeStart: services =>
                {
                    if (node == "source")
                        SourceStore.Install(
                            services,
                            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(_spotId)
                        );
                }
            );
    }
}
