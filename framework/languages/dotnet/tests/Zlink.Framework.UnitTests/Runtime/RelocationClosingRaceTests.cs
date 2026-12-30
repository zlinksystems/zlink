using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class RelocationClosingRaceTests
{
    private const string MeshName = "closing-race";
    private const string EntryActorType = "closing-race-actor";
    private const string UserSpotType = "closing-race-user-spot";
    private const string PerActorSpotType = "closing-race-per-actor-spot";
    private const string InstanceSpotType = "closing-race-instance-spot";
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(15);

    [Theory]
    [InlineData("generation")]
    [InlineData("owner")]
    public async Task Standalone_actor_closing_authority_mismatch_fails_relocation_decision(
        string mismatch
    )
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var actorId = $"mismatch-actor-{Guid.NewGuid():N}";
        _ = await source.CreateActorAsync(actorId);

        Assert.True(source.Runtime.TryGetActorState(actorId, out var actorState));
        var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(rawStore).ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            )
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out var payload)
        );
        var closing = found.Snapshot with
        {
            Payload = ZLinkActorAuthorityPayloadCodec.Encode(
                payload with
                {
                    State = ZLinkActorAuthorityState.Closing,
                }
            ),
        };
        closing = mismatch switch
        {
            "generation" => closing with { ObjectGeneration = closing.ObjectGeneration + 1 },
            "owner" => closing with
            {
                OwnerLeaseGeneration = closing.OwnerLeaseGeneration + 1,
                Payload = ZLinkActorAuthorityPayloadCodec.Encode(
                    payload with
                    {
                        State = ZLinkActorAuthorityState.Closing,
                        OwnerLeaseGeneration = payload.OwnerLeaseGeneration + 1,
                    }
                ),
            },
            _ => throw new ArgumentOutOfRangeException(nameof(mismatch)),
        };

        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await actorState
                .WaitForRelocationDecisionAsync(
                    CancellationToken.None,
                    new ZLinkAuthorityReadResult.Found(closing)
                )
                .AsTask()
        );
    }

    [Fact]
    public async Task Actor_closing_read_before_local_cleanup_is_skipped()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var actorId = $"closing-cleanup-{Guid.NewGuid():N}";
        _ = await source.CreateActorAsync(actorId);

        Assert.True(source.Runtime.TryGetActorState(actorId, out var actorState));
        var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(rawStore).ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            )
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out var payload)
        );
        var closing = found.Snapshot with
        {
            Payload = ZLinkActorAuthorityPayloadCodec.Encode(
                payload with
                {
                    State = ZLinkActorAuthorityState.Closing,
                }
            ),
        };
        _ = actorState.ClearAfterDestroy();
        Assert.Null(actorState.Context);
        Assert.Null(actorState.NativeActorRef);

        Assert.Equal(
            ZLinkRelocationEligibility.Skip,
            await actorState
                .WaitForRelocationDecisionAsync(
                    CancellationToken.None,
                    new ZLinkAuthorityReadResult.Found(closing)
                )
                .AsTask()
        );
    }

    [Fact]
    public async Task Actor_destroyed_before_different_generation_closing_read_is_skipped()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var actorId = $"closing-different-generation-{Guid.NewGuid():N}";
        _ = await source.CreateActorAsync(actorId);

        Assert.True(source.Runtime.TryGetActorState(actorId, out var actorState));
        var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(rawStore).ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            )
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out var payload)
        );
        var closing = found.Snapshot with
        {
            ObjectGeneration = found.Snapshot.ObjectGeneration + 1,
            Payload = ZLinkActorAuthorityPayloadCodec.Encode(
                payload with
                {
                    State = ZLinkActorAuthorityState.Closing,
                }
            ),
        };

        _ = actorState.ClearAfterDestroy();
        Assert.Null(actorState.Context);
        Assert.Null(actorState.NativeActorRef);

        Assert.Equal(
            ZLinkRelocationEligibility.Skip,
            await actorState
                .WaitForRelocationDecisionAsync(
                    CancellationToken.None,
                    new ZLinkAuthorityReadResult.Found(closing)
                )
                .AsTask()
        );
    }

    [Theory]
    [InlineData("generation")]
    [InlineData("owner")]
    public async Task Spot_closing_authority_mismatch_fails_relocation_decision(string mismatch)
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var spotId = $"mismatch-instance-{Guid.NewGuid():N}";
        _ = await source
            .SpotClient.RequestToSpot(spotId, new RacePing("init"))
            .InstanceSpot(InstanceSpotType)
            .InMesh(MeshName)
            .Timeout(Wait)
            .Async<RacePong>();

        var activation = Assert.IsType<ZLinkInstanceSpotActivation>(
            await source.Catalog.TryGetInstanceActivationAsync(spotId, InstanceSpotType, null)
        );
        var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(rawStore).ReadAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
            )
        );
        Assert.True(
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var payload
            )
        );
        var closing = found.Snapshot with
        {
            Payload = ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                payload with
                {
                    State = ZLinkInstanceSpotAuthorityState.Closing,
                }
            ),
        };
        closing = mismatch switch
        {
            "generation" => closing with { ObjectGeneration = closing.ObjectGeneration + 1 },
            "owner" => closing with
            {
                OwnerLeaseGeneration = closing.OwnerLeaseGeneration + 1,
                Payload = ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                    payload with
                    {
                        State = ZLinkInstanceSpotAuthorityState.Closing,
                        OwnerLeaseGeneration = payload.OwnerLeaseGeneration + 1,
                    }
                ),
            },
            _ => throw new ArgumentOutOfRangeException(nameof(mismatch)),
        };

        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await activation
                .WaitForRelocationDecisionAsync(CancellationToken.None, closing)
                .AsTask()
        );
    }

    public enum ObjectKind
    {
        Actor,
        UserSpot,
        InstanceSpot,
    }

    [Fact]
    public async Task Actor_destroyed_during_earlier_batch_is_not_relocated()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var shellCaptureEntered = Signal();
        var releaseShellCapture = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var shellSpot = await source.CreatePerActorSpotAsync();
        var actorId = $"actor-{Guid.NewGuid():N}";
        var actorRef = await source.CreateActorAsync(actorId);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Store.HoldNextWrite(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(shellSpot.SpotId),
            shellCaptureEntered,
            releaseShellCapture
        );

        var relocation = source.RelocateAsync();
        try
        {
            await shellCaptureEntered.Task.WaitAsync(Wait);
            Assert.True(await source.Actors.DestroyAsync(actorRef).AsTask().WaitAsync(Wait));
        }
        finally
        {
            releaseShellCapture.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.True(
            result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                && result.Reason == ZLinkFrameworkRelocationReason.None,
            $"Expected Relocated/None, got {result.Outcome}/{result.Reason} (state={source.State})."
        );
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
        Assert.Equal(0, source.Probe.CaptureCount(actorId));
        Assert.Equal(0, target.Probe.RestoreCount(actorId));
        Assert.Equal(
            target.NodeRid,
            (await ReadSpotAuthorityAsync(rawStore, shellSpot.SpotId))?.NodeRid
        );
        Assert.NotEqual(
            target.NodeRid,
            (await ReadActorAuthorityAsync(rawStore, actorId))?.NodeRid
        );
    }

    [Theory]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Spot_closed_during_earlier_batch_is_not_relocated(ObjectKind kind)
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var actorCaptureEntered = Signal();
        var releaseActorCapture = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var actorId = $"blocker-actor-{Guid.NewGuid():N}";
        _ = await source.CreateActorAsync(actorId);
        var targetObject = await source.CreateObjectAsync(kind);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Probe.HoldCapture(actorId, actorCaptureEntered, releaseActorCapture);

        var relocation = source.RelocateAsync();
        try
        {
            await actorCaptureEntered.Task.WaitAsync(Wait);
            Assert.True(await targetObject.CloseAsync().WaitAsync(Wait));
        }
        finally
        {
            releaseActorCapture.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.True(
            result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                && result.Reason == ZLinkFrameworkRelocationReason.None,
            $"Expected Relocated/None, got {result.Outcome}/{result.Reason} (state={source.State})."
        );
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
        Assert.Equal(0, source.Probe.CaptureCount(targetObject.Id));
        Assert.Equal(0, target.Probe.RestoreCount(targetObject.Id));
        Assert.Equal(target.NodeRid, (await ReadActorAuthorityAsync(rawStore, actorId))?.NodeRid);
        var spotAuthority = await ReadSpotAuthorityAsync(rawStore, targetObject.Id);
        Assert.True(spotAuthority is null || spotAuthority.Value.NodeRid != target.NodeRid);
    }

    [Fact]
    public async Task Spot_closed_and_disposed_after_snapshot_with_other_spot_and_actor_is_skipped()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var actorCaptureEntered = Signal();
        var releaseActorCapture = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var actorId = $"snapshot-actor-{Guid.NewGuid():N}";
        _ = await source.CreateActorAsync(actorId);
        var keptSpot = await source.CreateUserSpotAsync();
        var closedSpot = await source.CreateUserSpotAsync();
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Probe.HoldCapture(actorId, actorCaptureEntered, releaseActorCapture);

        var relocation = source.RelocateAsync();
        try
        {
            await actorCaptureEntered.Task.WaitAsync(Wait);
            Assert.True(await source.Spots.CloseAsync(closedSpot).AsTask().WaitAsync(Wait));
            // Wait until the closed Spot's authority is completely released and disposed.
            Assert.Null(await ReadSpotAuthorityAsync(rawStore, closedSpot.SpotId));
        }
        finally
        {
            releaseActorCapture.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.True(
            result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                && result.Reason == ZLinkFrameworkRelocationReason.None,
            $"Expected Relocated/None, got {result.Outcome}/{result.Reason} (state={source.State})."
        );
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
        Assert.Equal(target.NodeRid, (await ReadActorAuthorityAsync(rawStore, actorId))?.NodeRid);
        Assert.Equal(
            target.NodeRid,
            (await ReadSpotAuthorityAsync(rawStore, keptSpot.SpotId))?.NodeRid
        );
        Assert.Null(await ReadSpotAuthorityAsync(rawStore, closedSpot.SpotId));
        Assert.Equal(0, source.Probe.CaptureCount(closedSpot.SpotId));
    }

    [Fact]
    public async Task Preflight_skips_spot_closed_and_disposed_after_snapshot()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var scanEntered = Signal();
        var releaseScan = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var keptSpot = await source.CreateUserSpotAsync();
        var closedA = await source.CreateUserSpotAsync();
        var closedB = await source.CreateUserSpotAsync();
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        var preflight = source.Store.RunWithScanHold(
            scanEntered,
            releaseScan,
            () =>
                source
                    .Runtime.PreflightRetireAsync(
                        ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        source.Runtime.Registration.ApplicationVersion,
                        CancellationToken.None
                    )
                    .AsTask()
        );
        try
        {
            await scanEntered.Task.WaitAsync(Wait);
            Assert.True(await source.Spots.CloseAsync(closedA).AsTask().WaitAsync(Wait));
            Assert.True(await source.Spots.CloseAsync(closedB).AsTask().WaitAsync(Wait));
            Assert.Null(await ReadSpotAuthorityAsync(rawStore, closedA.SpotId));
            Assert.Null(await ReadSpotAuthorityAsync(rawStore, closedB.SpotId));
        }
        finally
        {
            releaseScan.TrySetResult();
        }

        Assert.Null(await preflight.WaitAsync(Wait));
        Assert.Null(await ReadSpotAuthorityAsync(rawStore, closedA.SpotId));
        Assert.Null(await ReadSpotAuthorityAsync(rawStore, closedB.SpotId));
        Assert.Equal(0, source.Probe.CaptureCount(closedA.SpotId));
        Assert.Equal(0, source.Probe.CaptureCount(closedB.SpotId));
    }

    [Theory]
    [InlineData(ObjectKind.Actor)]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Relocation_waits_for_closing_write_and_skips_when_committed(ObjectKind kind)
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var closingStarted = Signal();
        var releaseClosing = Signal();
        var meshName = $"closing-race-{Guid.NewGuid():N}";
        using var metrics = new RelocationMetricCounter(meshName);

        await using var source = await RaceHost.StartAsync(
            "source",
            rawStore,
            roots,
            meshName: meshName
        );
        var companion = await source.CreateObjectAsync(kind);
        var targetObject = await source.CreateObjectAsync(kind);
        await using var target = await RaceHost.StartAsync(
            "target",
            rawStore,
            roots,
            meshName: meshName
        );
        await WaitForPeersAsync(source, target);

        source.Store.HoldClosingWrite(targetObject.AuthorityKey, closingStarted, releaseClosing);

        var closeTask = targetObject.CloseAsync();
        await closingStarted.Task.WaitAsync(Wait);

        var relocation = source.RelocateAsync();
        try
        {
            // While the Closing authority write is in flight, the companion moves and relocation waits.
            await WaitForAuthorityOwnerAsync(rawStore, kind, companion.Id, target.NodeRid);
            Assert.False(relocation.IsCompleted);
            Assert.Equal(0, source.Probe.CaptureCount(targetObject.Id));
        }
        finally
        {
            releaseClosing.TrySetResult();
        }

        Assert.True(await closeTask.WaitAsync(Wait));
        var result = await relocation.WaitAsync(Wait);
        Assert.True(
            result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                && result.Reason == ZLinkFrameworkRelocationReason.None,
            $"Expected Relocated/None, got {result.Outcome}/{result.Reason} (state={source.State})."
        );
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
        Assert.Equal(0, source.Probe.CaptureCount(targetObject.Id));
        Assert.Equal(0, target.Probe.RestoreCount(targetObject.Id));
        Assert.Equal(1, metrics.Started);
        Assert.Equal(1, metrics.Completed);
        var authority = await ReadAuthorityAsync(rawStore, kind, targetObject.Id);
        Assert.True(authority is null || authority.Value.NodeRid != target.NodeRid);
    }

    [Theory]
    [InlineData(ObjectKind.Actor)]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Relocation_waits_for_closing_write_and_moves_when_write_fails(ObjectKind kind)
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var closingStarted = Signal();
        var releaseClosing = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var companion = await source.CreateObjectAsync(kind);
        var targetObject = await source.CreateObjectAsync(kind);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Store.FailClosingWrite(
            targetObject.AuthorityKey,
            closingStarted,
            releaseClosing,
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "closing write rejected"
            )
        );

        var closeTask = targetObject.CloseAsync();
        await closingStarted.Task.WaitAsync(Wait);

        var relocation = source.RelocateAsync();
        try
        {
            await WaitForAuthorityOwnerAsync(rawStore, kind, companion.Id, target.NodeRid);
            Assert.False(relocation.IsCompleted);
            Assert.Equal(0, source.Probe.CaptureCount(targetObject.Id));
        }
        finally
        {
            releaseClosing.TrySetResult();
        }

        var closeError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            closeTask.WaitAsync(Wait)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, closeError.Kind);
        var result = await relocation.WaitAsync(Wait);
        Assert.True(
            result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                && result.Reason == ZLinkFrameworkRelocationReason.None,
            $"Expected Relocated/None, got {result.Outcome}/{result.Reason} (state={source.State})."
        );
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
        Assert.Equal(1, source.Probe.CaptureCount(targetObject.Id));
        Assert.Equal(1, target.Probe.RestoreCount(targetObject.Id));
        var authority = await ReadAuthorityAsync(rawStore, kind, targetObject.Id);
        Assert.NotNull(authority);
        Assert.Equal(target.NodeRid, authority.Value.NodeRid);
    }

    [Theory]
    [InlineData(ObjectKind.Actor)]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Closing_write_without_response_is_settled_by_authority_read(ObjectKind kind)
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var readBackObserved = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var targetObject = await source.CreateObjectAsync(kind);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Store.DropClosingWriteResponse(targetObject.AuthorityKey, readBackObserved);

        var closeTask = targetObject.CloseAsync();
        Assert.True(await closeTask.WaitAsync(Wait));
        await readBackObserved.Task.WaitAsync(Wait);

        var result = await source.RelocateAsync().WaitAsync(Wait);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
        Assert.Equal(0, source.Probe.CaptureCount(targetObject.Id));
        Assert.Equal(0, target.Probe.RestoreCount(targetObject.Id));
        var authority = await ReadAuthorityAsync(rawStore, kind, targetObject.Id);
        Assert.True(authority is null || authority.Value.NodeRid != target.NodeRid);
    }

    [Theory]
    [InlineData(ObjectKind.Actor)]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Relocated_completes_before_skipped_object_cleanup_finishes(ObjectKind kind)
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var cleanupEntered = Signal();
        var releaseCleanup = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var targetObject = await source.CreateObjectAsync(kind);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        if (kind == ObjectKind.Actor)
            source.Store.HoldDelete(targetObject.AuthorityKey, cleanupEntered, releaseCleanup);
        else
            source.Probe.HoldClosingCallback(targetObject.Id, cleanupEntered, releaseCleanup);

        var closeTask = targetObject.CloseAsync();
        await cleanupEntered.Task.WaitAsync(Wait);

        try
        {
            var result = await source.RelocateAsync().WaitAsync(Wait);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
            Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
            Assert.False(releaseCleanup.Task.IsCompleted);
            Assert.Equal(0, source.Probe.CaptureCount(targetObject.Id));
            Assert.Equal(0, target.Probe.RestoreCount(targetObject.Id));
        }
        finally
        {
            releaseCleanup.TrySetResult();
        }

        Assert.True(await closeTask.WaitAsync(Wait));
        if (kind == ObjectKind.Actor)
            await ActorDestroyTerminal.WaitAsync(source.Runtime, targetObject.Id).WaitAsync(Wait);
        else
            Assert.Equal(1, source.Probe.ClosingCallbackCount(targetObject.Id));
        var authority = await ReadAuthorityAsync(rawStore, kind, targetObject.Id);
        Assert.Null(authority);
    }

    [Theory]
    [InlineData(ObjectKind.Actor)]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Closing_write_and_readback_failures_still_skip_and_retry_closes(
        ObjectKind kind
    )
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var readBackFailed = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var targetObject = await source.CreateObjectAsync(kind);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Store.DropClosingWriteResponse(
            targetObject.AuthorityKey,
            readBackFailed,
            failReadBackOnce: true
        );

        var closeError = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            targetObject.CloseAsync().WaitAsync(Wait)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, closeError.Kind);
        await readBackFailed.Task.WaitAsync(Wait);
        // Complete a Store read so reachability reflects the recovered Store before relocation.
        _ = await source
            .Runtime.Services.GetRequiredService<ZLinkLocationRuntime>()
            .Store.ReadAuthorityAsync(targetObject.AuthorityKey, CancellationToken.None);

        var result = await source.RelocateAsync().WaitAsync(Wait);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
        Assert.Equal(0, source.Probe.CaptureCount(targetObject.Id));
        Assert.Equal(0, target.Probe.RestoreCount(targetObject.Id));

        Assert.True(await targetObject.CloseAsync().WaitAsync(Wait));
        if (kind == ObjectKind.Actor)
            await ActorDestroyTerminal.WaitAsync(source.Runtime, targetObject.Id).WaitAsync(Wait);
        Assert.Null(await ReadAuthorityAsync(rawStore, kind, targetObject.Id));
    }

    [Theory]
    [InlineData(ObjectKind.Actor)]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Relocation_deadline_during_pending_closing_wait_uses_existing_deadline(
        ObjectKind kind
    )
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var closingStarted = Signal();
        var releaseClosing = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var targetObject = await source.CreateObjectAsync(kind);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Store.HoldClosingWrite(targetObject.AuthorityKey, closingStarted, releaseClosing);

        var closeTask = targetObject.CloseAsync();
        await closingStarted.Task.WaitAsync(Wait);

        try
        {
            var result = await source.RelocateAsync(TimeSpan.FromMilliseconds(250)).WaitAsync(Wait);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.DeadlineExceeded, result.Reason);
            Assert.Equal(0, source.Probe.CaptureCount(targetObject.Id));
            Assert.False(releaseClosing.Task.IsCompleted);
        }
        finally
        {
            releaseClosing.TrySetResult();
        }

        Assert.True(await closeTask.WaitAsync(Wait));
    }

    [Theory]
    [InlineData(ObjectKind.Actor)]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Destroy_or_close_succeeds_after_failed_capture_restores_object(
        ObjectKind kind
    )
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var captureEntered = Signal();
        var releaseCapture = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var targetObject = await source.CreateObjectAsync(kind);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Probe.HoldCapture(
            targetObject.Id,
            captureEntered,
            releaseCapture,
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "capture rejected",
                ZLinkRetryAdvice.DoNotRetry
            )
            {
                FrameworkFailureCode = 1,
            }
        );

        var relocation = source.RelocateAsync();
        try
        {
            await captureEntered.Task.WaitAsync(Wait);
            var closeDuringCapture =
                kind == ObjectKind.InstanceSpot
                    ? source.CloseInstanceDirectAsync(targetObject.Id)
                    : targetObject.CloseAsync();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                closeDuringCapture.WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        }
        finally
        {
            releaseCapture.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, source.State);
        Assert.True(await targetObject.CloseAsync().WaitAsync(Wait));
        if (kind == ObjectKind.Actor)
            await ActorDestroyTerminal.WaitAsync(source.Runtime, targetObject.Id).WaitAsync(Wait);
        Assert.Null(await ReadAuthorityAsync(rawStore, kind, targetObject.Id));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SpotWide_preflight_uses_current_members(bool holdDelete)
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var spot = await source.CreateUserSpotAsync();
        var actor = await source.CreateActorAsync($"a-{Guid.NewGuid():N}");
        var kept = await source.CreateActorAsync($"b-{Guid.NewGuid():N}");
        await source.JoinActorToSpotAsync(actor.ActorId, spot.SpotId);
        await source.JoinActorToSpotAsync(kept.ActorId, spot.SpotId);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        Assert.True(source.Runtime.TryGetActorState(actor.ActorId, out var state));
        var member = Assert.IsType<RaceActor>(state.Actor);
        var context = Assert.IsAssignableFrom<IZLinkSpotContext>(state.LiveActivation);
        var inventory = Signal();
        using var resume = new ManualResetEventSlim();
        var deleting = Signal();
        var releaseDelete = Signal();
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId);
        source.Store.HoldDelete(key, deleting, releaseDelete);
        member.ObserveContext = () =>
        {
            member.ObserveContext = null;
            inventory.TrySetResult();
            Assert.True(resume.Wait(Wait));
        };
        var relocation = Task.Run(() => source.RelocateAsync());
        try
        {
            await inventory.Task.WaitAsync(Wait);
            await context.LeaveActorAsync(member).AsTask().WaitAsync(Wait);
            Assert.True(await source.Actors.DestroyAsync(actor).AsTask().WaitAsync(Wait));
            await deleting.Task.WaitAsync(Wait);
            if (!holdDelete)
            {
                releaseDelete.TrySetResult();
                using var deadline = new CancellationTokenSource(Wait);
                while (source.Runtime.TryGetActorState(actor.ActorId, out _))
                    await Task.Delay(5, deadline.Token);
            }
            resume.Set();
            var result = await relocation.WaitAsync(Wait);
            Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
            Assert.Equal(
                target.NodeRid,
                (await ReadSpotAuthorityAsync(rawStore, spot.SpotId))?.NodeRid
            );
            Assert.Equal(
                target.NodeRid,
                (await ReadActorAuthorityAsync(rawStore, kept.ActorId))?.NodeRid
            );
            Assert.Equal(0, source.Probe.CaptureCount(actor.ActorId));
            Assert.Equal(1, source.Probe.CaptureCount(kept.ActorId));
            var removed = await ReadActorAuthorityAsync(rawStore, actor.ActorId);
            if (holdDelete)
                Assert.True(
                    removed is { IsClosing: true } && removed.Value.NodeRid == source.NodeRid
                );
            else
            {
                Assert.Null(removed);
                Assert.False(source.Runtime.TryGetActorState(actor.ActorId, out _));
            }
        }
        finally
        {
            resume.Set();
            releaseDelete.TrySetResult();
        }
    }

    [Fact]
    public async Task SpotWide_member_authority_follows_the_source_seal()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var spot = await source.CreateUserSpotAsync();
        var actor = await source.CreateActorAsync($"member-{Guid.NewGuid():N}");
        await source.JoinActorToSpotAsync(actor.ActorId, spot.SpotId);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        Assert.True(source.Runtime.TryGetActorState(actor.ActorId, out var state));
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId);
        var reading = Signal();
        var resume = Signal();
        var closing = Signal();
        var releaseClosing = Signal();
        releaseClosing.SetResult();
        source.Store.HoldClosingWrite(key, closing, releaseClosing);
        source.Store.HoldMemberRead(key, state, reading, resume);
        var relocation = source.RelocateAsync();
        try
        {
            await reading.Task.WaitAsync(Wait);
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                source.Actors.DestroyAsync(actor).AsTask().WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        }
        finally
        {
            resume.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
        Assert.False(closing.Task.IsCompleted);
        var repository = new ZLinkProviderLocationRepository(rawStore);
        var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(key)
        );
        Assert.Equal(actor.ObjectGeneration, found.Snapshot.ObjectGeneration);
        Assert.Equal(target.NodeRid, found.Snapshot.Allocation.Descriptor.Rid);
        Assert.Equal(
            target.NodeRid,
            (await ReadSpotAuthorityAsync(rawStore, spot.SpotId))?.NodeRid
        );
    }

    [Fact]
    public async Task SpotWide_member_actor_destroy_during_capture_fails_with_unavailable()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var captureEntered = Signal();
        var releaseCapture = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var spotRef = await source.CreateUserSpotAsync();
        var actorId = $"member-actor-{Guid.NewGuid():N}";
        var actorRef = await source.CreateActorAsync(actorId);
        await source.JoinActorToSpotAsync(actorId, spotRef.SpotId);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Probe.HoldCapture(spotRef.SpotId, captureEntered, releaseCapture);

        var relocation = source.RelocateAsync();
        try
        {
            await captureEntered.Task.WaitAsync(Wait);
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                source.Actors.DestroyAsync(actorRef).AsTask().WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        }
        finally
        {
            releaseCapture.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.True(
            result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                && result.Reason == ZLinkFrameworkRelocationReason.None,
            $"Expected Relocated/None, got {result.Outcome}/{result.Reason} (state={source.State})."
        );
        Assert.Equal(
            target.NodeRid,
            (await ReadSpotAuthorityAsync(rawStore, spotRef.SpotId))?.NodeRid
        );
        Assert.Equal(target.NodeRid, (await ReadActorAuthorityAsync(rawStore, actorId))?.NodeRid);
    }

    [Fact]
    public async Task PerActor_User_Spot_follows_host_relocation_order()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RaceHost.StartAsync("source", store, roots);
        var spot = await source.CreatePerActorSpotAsync();
        var ids = new[] { $"a-{Guid.NewGuid():N}", $"b-{Guid.NewGuid():N}" };
        foreach (var id in ids)
        {
            await source.CreateActorAsync(id);
            await source.JoinActorToSpotAsync(id, spot.SpotId);
            Assert.Equal($"{spot.SpotId}/2", (await source.PingMemberAsync(id, "initial")).Marker);
        }
        source.Probe.MemberCalls.Clear();
        await using var target = await RaceHost.StartAsync("target", store, roots);
        await WaitForPeersAsync(source, target);
        var entered = Signal();
        var release = Signal();
        var firstCaptureEntered = Signal();
        var releaseFirstCapture = Signal();
        Assert.True(source.Runtime.TryGetActorState(ids[1], out var member));
        source.Store.HoldMemberRead(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(ids[1]),
            member,
            entered,
            release
        );
        source.Probe.HoldCapture(ids[0], firstCaptureEntered, releaseFirstCapture);
        var relocation = source.RelocateAsync();
        try
        {
            await entered.Task.WaitAsync(Wait);
            Assert.Equal(
                target.NodeRid,
                (await ReadSpotAuthorityAsync(store, spot.SpotId))?.NodeRid
            );
            var pending = target.PingMemberAsync(ids[0], "pending");
            await firstCaptureEntered.Task.WaitAsync(Wait);
            await WaitForPendingActorHandoffFrameAsync(source, ids[0]).WaitAsync(Wait);
            Assert.False(pending.IsCompleted);
            releaseFirstCapture.TrySetResult();
            await WaitForAuthorityOwnerAsync(store, ObjectKind.Actor, ids[0], target.NodeRid);
            Assert.Equal(source.NodeRid, (await ReadActorAuthorityAsync(store, ids[1]))?.NodeRid);
            Assert.True(target.Runtime.TryGetActorState(ids[0], out var moved));
            Assert.Equal(spot.SpotId, moved.SpotId);
            Assert.Equal($"{spot.SpotId}/3", (await pending.WaitAsync(Wait)).Marker);
            Assert.Equal(
                $"{spot.SpotId}/4",
                (await target.PingMemberAsync(ids[0], "marker")).Marker
            );
            Assert.Equal(
                $"{spot.SpotId}/3",
                (await target.PingMemberAsync(ids[1], "source")).Marker
            );
        }
        finally
        {
            releaseFirstCapture.TrySetResult();
            release.TrySetResult();
        }
        var result = await relocation.WaitAsync(Wait);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
        Assert.Single(target.Probe.MemberCalls.Where(call => call == (ids[0], "pending")));
        Assert.Single(target.Probe.MemberCalls.Where(call => call == (ids[0], "marker")));
        Assert.Single(source.Probe.MemberCalls.Where(call => call == (ids[1], "source")));
        Assert.Equal(2, target.Probe.MemberCalls.Count);
        Assert.Single(source.Probe.MemberCalls);
        foreach (var id in ids)
        {
            Assert.Equal(target.NodeRid, (await ReadActorAuthorityAsync(store, id))?.NodeRid);
            Assert.Equal(1, target.Probe.RestoreCount(id));
            var finalMarker = id == ids[0] ? $"{spot.SpotId}/5" : $"{spot.SpotId}/4";
            Assert.Equal(finalMarker, (await target.PingMemberAsync(id, "final")).Marker);
        }
    }

    [Fact]
    public Task CanonicalTargetStagingRejectsAnOmittedSpotMember() =>
        RunCanonicalTargetStagingAsync(null);

    [Theory]
    [InlineData("same")]
    [InlineData("unavailable")]
    [InlineData("missing")]
    [InlineData("changed")]
    public Task Spot_target_authority_follows_relocation_flow_section_nine(string reading) =>
        RunCanonicalTargetStagingAsync(reading);

    private static async Task RunCanonicalTargetStagingAsync(string? reading)
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RaceHost.StartAsync("source", store, roots);
        var spot = await source.CreateUserSpotAsync();
        var actor = await source.CreateActorAsync($"member-{Guid.NewGuid():N}");
        await source.JoinActorToSpotAsync(actor.ActorId, spot.SpotId);
        await using var target = await RaceHost.StartAsync("target", store, roots);
        await WaitForPeersAsync(source, target);

        var repository = new ZLinkProviderLocationRepository(store);
        var spotSnapshot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spot.SpotId)
                )
            )
            .Snapshot;
        var actorSnapshot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId)
                )
            )
            .Snapshot;
        var root = new ZLinkRelocationParticipantEnvelope(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spot.SpotId),
            ZLinkPlacementObjectKind.UserSpot,
            spotSnapshot.ObjectGeneration,
            spotSnapshot.AuthorityOwnerGeneration,
            BitConverter.GetBytes(0),
            [],
            []
        );
        var member = new ZLinkRelocationParticipantEnvelope(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId),
            ZLinkPlacementObjectKind.Actor,
            actorSnapshot.ObjectGeneration,
            actorSnapshot.AuthorityOwnerGeneration,
            BitConverter.GetBytes(1),
            [],
            []
        );
        var aggregateId = Guid.NewGuid();
        var rootPublication = new ZLinkAggregateRelocationParticipant(
            root,
            spotSnapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            spotSnapshot.Payload,
            ReadOnlyMemory<byte>.Empty
        );
        var memberPublication = new ZLinkAggregateRelocationParticipant(
            member,
            actorSnapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            actorSnapshot.Payload,
            ReadOnlyMemory<byte>.Empty
        );
        var rootInventory = new ZLinkRelocationEnvelope(
            aggregateId,
            1,
            ZLinkAggregateInventoryDigest.Compute([rootPublication]),
            [root]
        );
        var completeInventory = new ZLinkRelocationEnvelope(
            aggregateId,
            1,
            ZLinkAggregateInventoryDigest.Compute([rootPublication, memberPublication]),
            [root, member]
        );
        var rootEnvelope = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(
            ZLinkCanonicalSpotRelocationWriter.CreateInitial(
                rootInventory,
                spot.SpotId,
                UserSpotType,
                target.NodeRid,
                1
            )
        );
        var completeEnvelope = GeneratedRelocationCodecConformanceTests.DecodeWriterOutput(
            ZLinkCanonicalSpotRelocationWriter.CreateInitial(
                completeInventory,
                spot.SpotId,
                UserSpotType,
                target.NodeRid,
                1
            )
        );
        var sourceOwner =
            source.Runtime.LocationLifecycle?.OwnerToken ?? throw new InvalidOperationException();
        var targetOwner =
            target.Runtime.LocationLifecycle?.OwnerToken ?? throw new InvalidOperationException();
        var sourceGeneration = source
            .Runtime.GetMeshNodeRuntime(MeshName)
            .Node.MeshStatus()
            .LifecycleGeneration;
        var targetGeneration = target
            .Runtime.GetMeshNodeRuntime(MeshName)
            .Node.MeshStatus()
            .LifecycleGeneration;
        var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(7, 9),
            ZLinkAuthorityRelocation.FirstAttempt,
            new(
                sourceOwner.OwnerId,
                checked((ulong)sourceOwner.LeaseGeneration),
                source.NodeRid,
                sourceGeneration,
                spotSnapshot.StoreVersion
            ),
            new(
                target.NodeRid,
                targetGeneration,
                targetOwner.OwnerId,
                checked((ulong)targetOwner.LeaseGeneration)
            ),
            ZLinkRelocationRole.Source,
            new(
                (byte)ZLinkPlacementObjectKind.UserSpot,
                string.Empty,
                spot.SpotId,
                spotSnapshot.ObjectGeneration,
                spotSnapshot.AuthorityOwnerGeneration
            ),
            source.NodeRid,
            sourceGeneration,
            0,
            0,
            0,
            1,
            checked((ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds())
        );
        if (reading is null)
        {
            var targetRuntime =
                target.Runtime.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();

            await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
                targetRuntime
                    .StageCanonicalInboundAsync(
                        MeshName,
                        prepare,
                        rootEnvelope,
                        source.NodeRid,
                        CancellationToken.None
                    )
                    .AsTask()
            );
            await targetRuntime.StageCanonicalInboundAsync(
                MeshName,
                prepare,
                completeEnvelope,
                source.NodeRid,
                CancellationToken.None
            );
            return;
        }

        var registration = new ZLinkFrameworkRegistration
        {
            Locations = { _repository = repository },
        };
        var staging = new ZLinkSpotRetireTargetRuntime(
            target.Runtime.Services,
            target.Runtime,
            registration
        );
        var context = await staging.ReadStageContextAsync(
            MeshName,
            prepare,
            completeEnvelope,
            CancellationToken.None
        );
        var claim = new ZLinkTargetPreparation(prepare, [root.AuthorityKey, member.AuthorityKey]);
        var preparations = target.Runtime.TargetPreparations;
        Assert.Null(preparations.ClaimPreparation(claim));
        await staging.StageCanonicalInboundAsync(
            context,
            completeEnvelope,
            source.NodeRid,
            CancellationToken.None,
            claim
        );
        preparations.FinishPreparation(claim);
        var stage = Assert.Single(staging.ActiveStages);
        var probe = new TargetAuthorityProbe(
            reading,
            root.AuthorityKey,
            spotSnapshot,
            actorSnapshot
        );
        registration.Locations._repository = probe;
        var next = new ZLinkTargetPreparation(
            prepare with
            {
                RelocationId = new(7, 10),
            },
            claim.Keys
        );
        Assert.Same(claim, preparations.ClaimPreparation(next));
        using var stop = new CancellationTokenSource();
        var waiting = claim.WaitAsync(next, stop.Token);
        if (reading is "same" or "unavailable")
        {
            await probe.MemberRead.Task.WaitAsync(Wait);
            // Wait until the observer has interpreted the read and released publication.
            await stage.PublishGate.WaitAsync().WaitAsync(Wait);
            stage.PublishGate.Release();
            Assert.False(waiting.IsCompleted);
            Assert.False(stage.Terminal.Task.IsCompleted);
            Assert.Same(stage, Assert.Single(staging.ActiveStages));
            Assert.Equal(0, probe.Aborts);
            stop.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
            Assert.Same(claim, preparations.ClaimPreparation(next));
            probe.Reading = "missing";
            waiting = claim.WaitAsync(next, CancellationToken.None);
        }
        await waiting.WaitAsync(Wait);
        Assert.Equal(1, probe.Aborts);
        Assert.True(stage.Terminal.Task.IsCompletedSuccessfully);
        Assert.Equal(TargetStageAbortState.Aborted, stage.AbortState);
        Assert.Empty(staging.ActiveStages);
        Assert.Null(preparations.ClaimPreparation(next));
        preparations.FinishPreparation(next);
    }

    private sealed class TargetAuthorityProbe(
        string reading,
        ZLinkAuthorityKey root,
        ZLinkAuthoritySnapshot spot,
        ZLinkAuthoritySnapshot actor
    ) : ZLinkLocationStoreTestDouble
    {
        internal string Reading { get; set; } = reading;
        internal TaskCompletionSource MemberRead { get; } = Signal();
        internal int Aborts { get; private set; }

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            // Background reconciliation only sees the unchanged source Spot. The
            // waiting Prepare must also inspect its member before deciding.
            if (key == root)
                return new(new ZLinkAuthorityReadResult.Found(spot));
            MemberRead.TrySetResult();
            return Reading switch
            {
                "same" => new(new ZLinkAuthorityReadResult.Found(actor)),
                "unavailable" => throw new IOException("Store unavailable"),
                "missing" => new(new ZLinkAuthorityReadResult.Missing(DateTimeOffset.UtcNow)),
                "changed" => new(
                    new ZLinkAuthorityReadResult.Found(actor with { StoreVersion = "next" })
                ),
                _ => throw new InvalidOperationException(),
            };
        }

        public override ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        )
        {
            Aborts++;
            return new(ZLinkAggregateAbortResult.Aborted);
        }
    }

    [Fact]
    public async Task PerActor_member_destroy_during_capture_fails_with_unavailable_and_restores()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var captureEntered = Signal();
        var releaseCapture = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var spot = await source.CreatePerActorSpotAsync();
        var actor = await source.CreateActorAsync($"member-{Guid.NewGuid():N}");
        await source.JoinActorToSpotAsync(actor.ActorId, spot.SpotId);
        Assert.True(source.Runtime.TryGetActorState(actor.ActorId, out _));
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Probe.HoldCapture(actor.ActorId, captureEntered, releaseCapture);
        var relocation = source.RelocateAsync();
        try
        {
            await captureEntered.Task.WaitAsync(Wait);
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                source.Actors.DestroyAsync(actor).AsTask().WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        }
        finally
        {
            releaseCapture.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
        Assert.Equal(
            target.NodeRid,
            (await ReadSpotAuthorityAsync(rawStore, spot.SpotId))?.NodeRid
        );
        Assert.Equal(
            target.NodeRid,
            (await ReadActorAuthorityAsync(rawStore, actor.ActorId))?.NodeRid
        );
        Assert.Equal(1, target.Probe.RestoreCount(actor.ActorId));
    }

    [Fact]
    public async Task Empty_PerActor_shell_close_closing_first_skips_shell()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var cleanupEntered = Signal();
        var releaseCleanup = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var shell = await source.CreatePerActorSpotAsync();
        var companion = await source.CreateActorAsync($"companion-{Guid.NewGuid():N}");
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Store.HoldDelete(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(shell.SpotId),
            cleanupEntered,
            releaseCleanup
        );
        var close = source.Spots.CloseAsync(shell).AsTask();
        await cleanupEntered.Task.WaitAsync(Wait);

        try
        {
            var result = await source.RelocateAsync().WaitAsync(Wait);
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
            Assert.Equal(
                target.NodeRid,
                (await ReadActorAuthorityAsync(rawStore, companion.ActorId))?.NodeRid
            );
            Assert.Equal(0, source.Probe.CaptureCount(shell.SpotId));
            Assert.Equal(0, target.Probe.RestoreCount(shell.SpotId));
            var shellAuthority = await ReadSpotAuthorityAsync(rawStore, shell.SpotId);
            Assert.True(
                shellAuthority is { IsClosing: true }
                    && shellAuthority.Value.NodeRid == source.NodeRid
            );
        }
        finally
        {
            releaseCleanup.TrySetResult();
        }

        Assert.True(await close.WaitAsync(Wait));
    }

    [Fact]
    public async Task Empty_PerActor_shell_close_during_seal_fails_with_unavailable_and_relocates()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var sealEntered = Signal();
        var releaseSeal = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var shell = await source.CreatePerActorSpotAsync();
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Store.HoldNextWrite(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(shell.SpotId),
            sealEntered,
            releaseSeal
        );
        var relocation = source.RelocateAsync();
        try
        {
            await sealEntered.Task.WaitAsync(Wait);
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                source.Spots.CloseAsync(shell).AsTask().WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        }
        finally
        {
            releaseSeal.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
        Assert.Equal(
            target.NodeRid,
            (await ReadSpotAuthorityAsync(rawStore, shell.SpotId))?.NodeRid
        );
        Assert.Equal(0, source.Probe.CaptureCount(shell.SpotId));
        Assert.Equal(0, target.Probe.RestoreCount(shell.SpotId));
    }

    [Fact]
    public async Task Actor_with_missing_authority_before_relocation_is_skipped()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var captureEntered = Signal();
        var releaseCapture = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var shellSpot = await source.CreatePerActorSpotAsync();
        var actorId = $"missing-actor-{Guid.NewGuid():N}";
        var actorRef = await source.CreateActorAsync(actorId);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        var repository = new ZLinkProviderLocationRepository(rawStore);
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var initial = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(actorKey))
            .Snapshot;
        source.Store.HoldNextWrite(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(shellSpot.SpotId),
            captureEntered,
            releaseCapture
        );

        var relocation = source.RelocateAsync();
        try
        {
            await captureEntered.Task.WaitAsync(Wait);
            // Remove the authority row to simulate a destroy that finished releasing its record.
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                await repository.CompareExchangeAuthorityAsync(
                    actorKey,
                    initial.StoreVersion,
                    new ZLinkAuthorityMutation.Delete()
                )
            );
            Assert.Null(await ReadActorAuthorityAsync(rawStore, actorId));
        }
        finally
        {
            releaseCapture.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.True(
            result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                && result.Reason == ZLinkFrameworkRelocationReason.None,
            $"Expected Relocated/None, got {result.Outcome}/{result.Reason} (state={source.State})."
        );
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
        Assert.Equal(0, source.Probe.CaptureCount(actorId));
        Assert.Equal(0, target.Probe.RestoreCount(actorId));
        Assert.Null(await ReadActorAuthorityAsync(rawStore, actorId));
    }

    [Fact]
    public async Task Spot_relocate_preseal_failure_returns_not_committed_and_preserves_serving()
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var spotRef = await source.CreateUserSpotAsync();
        var actorId = $"preseal-member-{Guid.NewGuid():N}";
        _ = await source.CreateActorAsync(actorId);
        await source.JoinActorToSpotAsync(actorId, spotRef.SpotId);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Store.FailNextRead(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotRef.SpotId),
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "preseal authority read failed"
            )
        );

        var result = await source.RelocateAsync().WaitAsync(Wait);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, source.State);
    }

    [Fact]
    public async Task Relocate_deadline_during_polling_after_committed_unit_does_not_reopen_serving()
    {
        var reopened = false;
        var operations = new ZLinkDrainExecutionOperations(
            HasAutoConnect: false,
            HasLocationRuntime: false,
            QuiesceServingChannels: static _ => ValueTask.FromResult(true),
            MarkDraining: static _ => ValueTask.FromResult(true),
            RestoreServing: static _ => ValueTask.FromResult(true),
            SealApplicationAdmissions: static (_, _) => { },
            SealRelocatedAdmissions: static _ => { },
            PublishDrainingToPeers: static () => { },
            WaitForAcceptedOperations: static () => Task.CompletedTask,
            WaitForAcceptedActorHandoffs: static _ => Task.CompletedTask,
            DrainSpots: static (_, _, _, _) =>
                ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        0,
                        null,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                ),
            DrainRelocationWorkloads: static _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        Completed: false,
                        TerminalReason: null,
                        CommittedUnitCount: 1,
                        SourceTerminalized: true,
                        CommitKnowledge: ZLinkRelocationCommitKnowledge.Committed
                    )
                ),
            DrainStreamSessions: static (_, _) => ValueTask.FromResult(true),
            FreezeOwnerWrites: static _ => ValueTask.CompletedTask,
            CleanupOwner: static _ => ValueTask.CompletedTask,
            GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
            StopRuntime: static (_, _, _) => ValueTask.CompletedTask,
            ForceStopRuntime: static _ => ValueTask.CompletedTask,
            StopAutoConnect: static _ => ValueTask.CompletedTask,
            StopLocation: static _ => ValueTask.CompletedTask,
            CaptureRelocationFence: static () => new ZLinkRelocationAdmissionFence(1),
            AcquireRelocationRollback: static _ => new ZLinkRelocationRollbackLease(),
            ReopenRelocationAdmissions: (_, _) =>
            {
                reopened = true;
                return true;
            }
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromSeconds(10) }
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromMilliseconds(150));

        var result = await executor
            .ExecuteWithProgressAsync(
                ZLinkFrameworkLifecycleIntent.Relocate,
                TimeSpan.FromSeconds(10),
                null,
                deadline.Token
            )
            .AsTask()
            .WaitAsync(Wait);

        Assert.Equal(ZLinkDrainExecutionDisposition.RelocationError, result.Disposition);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, result.ForceReason);
        Assert.Equal(1UL, result.CommittedUnitCount);
        Assert.False(reopened);
    }

    [Theory]
    [InlineData(ObjectKind.Actor)]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Relocation_waiting_for_target_completes_when_last_object_closes(
        ObjectKind kind
    )
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var scanStarted = Signal();
        var cleanupEntered = Signal();
        var releaseCleanup = Signal();

        await using var source = await RaceHost.StartAsync(
            "source",
            rawStore,
            roots,
            pollingInterval: TimeSpan.FromSeconds(30)
        );
        var targetObject = await source.CreateObjectAsync(kind);
        if (kind == ObjectKind.Actor)
            source.Store.HoldDelete(targetObject.AuthorityKey, cleanupEntered, releaseCleanup);
        else
            source.Probe.HoldClosingCallback(targetObject.Id, cleanupEntered, releaseCleanup);

        source.Store.ObserveScans(scanStarted);
        var relocation = source.RelocateAsync(TimeSpan.FromSeconds(60));
        await scanStarted.Task.WaitAsync(Wait);
        Assert.False(relocation.IsCompleted);

        Task<bool> closeTask;
        try
        {
            closeTask = targetObject.CloseAsync();
            await cleanupEntered.Task.WaitAsync(Wait);

            var result = await relocation.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
            Assert.Equal(ZLinkFrameworkRelocationReason.None, result.Reason);
            Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
            Assert.False(releaseCleanup.Task.IsCompleted);
        }
        finally
        {
            releaseCleanup.TrySetResult();
        }

        Assert.True(await closeTask.WaitAsync(Wait));
        if (kind == ObjectKind.Actor)
            await ActorDestroyTerminal.WaitAsync(source.Runtime, targetObject.Id).WaitAsync(Wait);
        else
            Assert.Equal(1, source.Probe.ClosingCallbackCount(targetObject.Id));
        Assert.Null(await ReadAuthorityAsync(rawStore, kind, targetObject.Id));
    }

    [Theory]
    [InlineData(ObjectKind.Actor)]
    [InlineData(ObjectKind.UserSpot)]
    [InlineData(ObjectKind.InstanceSpot)]
    public async Task Close_or_destroy_during_capture_fails_with_unavailable_and_relocation_moves_object(
        ObjectKind kind
    )
    {
        var rawStore = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var captureEntered = Signal();
        var releaseCapture = Signal();

        await using var source = await RaceHost.StartAsync("source", rawStore, roots);
        var targetObject = await source.CreateObjectAsync(kind);
        await using var target = await RaceHost.StartAsync("target", rawStore, roots);
        await WaitForPeersAsync(source, target);

        source.Probe.HoldCapture(targetObject.Id, captureEntered, releaseCapture);

        var relocation = source.RelocateAsync();
        try
        {
            await captureEntered.Task.WaitAsync(Wait);
            var closeDuringCapture =
                kind == ObjectKind.InstanceSpot
                    ? source.CloseInstanceDirectAsync(targetObject.Id)
                    : targetObject.CloseAsync();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                closeDuringCapture.WaitAsync(Wait)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        }
        finally
        {
            releaseCapture.TrySetResult();
        }

        var result = await relocation.WaitAsync(Wait);
        Assert.True(
            result.Outcome == ZLinkFrameworkRelocationOutcome.Relocated
                && result.Reason == ZLinkFrameworkRelocationReason.None,
            $"Expected Relocated/None, got {result.Outcome}/{result.Reason} (state={source.State})."
        );
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, source.State);
        Assert.Equal(1, target.Probe.RestoreCount(targetObject.Id));
        var authority = await ReadAuthorityAsync(rawStore, kind, targetObject.Id);
        Assert.NotNull(authority);
        Assert.Equal(target.NodeRid, authority.Value.NodeRid);
    }

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task WaitForAuthorityOwnerAsync(
        IZLinkLocationStore store,
        ObjectKind kind,
        string objectId,
        RoutingId expectedOwnerRid
    )
    {
        using var deadline = new CancellationTokenSource(Wait);
        while (!deadline.IsCancellationRequested)
        {
            var authority = await ReadAuthorityAsync(store, kind, objectId);
            if (authority is { } found && found.NodeRid == expectedOwnerRid)
                return;
            await Task.Delay(5, deadline.Token);
        }
        Assert.Fail($"Authority '{objectId}' did not move to '{expectedOwnerRid}'.");
    }

    private static async Task WaitForPendingActorHandoffFrameAsync(RaceHost host, string actorId)
    {
        while (true)
        {
            if (
                host.Runtime.TryGetActorState(actorId, out var state)
                && await state.Handoff._lane.RunAsync(() => state.Handoff._frames.Count) == 1
            )
                return;
            await Task.Delay(1);
        }
    }

    private static async Task WaitForPeersAsync(RaceHost first, RaceHost second)
    {
        using var deadline = new CancellationTokenSource(Wait);
        while (
            first.Runtime.GetMeshNodeRuntime(first.MeshName).Node.Status().ActivePeerCount != 1
            || second.Runtime.GetMeshNodeRuntime(second.MeshName).Node.Status().ActivePeerCount != 1
        )
            await Task.Delay(10, deadline.Token);
    }

    private static async ValueTask<(RoutingId NodeRid, bool IsClosing)?> ReadAuthorityAsync(
        IZLinkLocationStore store,
        ObjectKind kind,
        string id
    ) =>
        kind == ObjectKind.Actor
            ? await ReadActorAuthorityAsync(store, id)
            : await ReadSpotAuthorityAsync(store, id);

    private static async ValueTask<(RoutingId NodeRid, bool IsClosing)?> ReadActorAuthorityAsync(
        IZLinkLocationStore store,
        string actorId
    )
    {
        var repository = new ZLinkProviderLocationRepository(store);
        var read = await repository.ReadAuthorityAsync(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );
        if (read is not ZLinkAuthorityReadResult.Found found)
            return null;
        return ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
            found.Snapshot.Payload.Span,
            out var payload
        )
            ? (payload.NodeRid, payload.State == ZLinkActorAuthorityState.Closing)
            : null;
    }

    private static async ValueTask<(RoutingId NodeRid, bool IsClosing)?> ReadSpotAuthorityAsync(
        IZLinkLocationStore store,
        string spotId
    )
    {
        var repository = new ZLinkProviderLocationRepository(store);
        var read = await repository.ReadAuthorityAsync(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
        );
        if (read is not ZLinkAuthorityReadResult.Found found)
            return null;
        if (ZLinkUserSpotAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out var user))
            return (user.NodeRid, user.State == ZLinkUserSpotAuthorityState.Closing);
        if (
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var instance
            )
        )
            return (instance.NodeRid, instance.State == ZLinkInstanceSpotAuthorityState.Closing);
        return (found.Snapshot.Allocation.Descriptor.Rid, false);
    }

    private sealed record RaceObjectHandle(
        string Id,
        ZLinkAuthorityKey AuthorityKey,
        Func<Task<bool>> CloseAsync
    );

    private sealed class RelocationMetricCounter : IDisposable
    {
        private readonly MeterListener _listener = new();
        private readonly string _meshName;
        private long _started;
        private long _completed;

        internal RelocationMetricCounter(string meshName)
        {
            _meshName = meshName;
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (
                    instrument.Meter.Name == ZLinkMeters.Framework
                    && instrument.Name is "zlink.relocation.started" or "zlink.relocation.completed"
                )
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>(
                (instrument, measurement, tags, _) =>
                {
                    foreach (var tag in tags)
                    {
                        if (
                            tag.Key == "mesh_name"
                            && string.Equals(
                                tag.Value?.ToString(),
                                _meshName,
                                StringComparison.Ordinal
                            )
                        )
                        {
                            if (instrument.Name == "zlink.relocation.started")
                                Interlocked.Add(ref _started, measurement);
                            else if (instrument.Name == "zlink.relocation.completed")
                                Interlocked.Add(ref _completed, measurement);
                            break;
                        }
                    }
                }
            );
            _listener.Start();
        }

        internal long Started => Interlocked.Read(ref _started);
        internal long Completed => Interlocked.Read(ref _completed);

        public void Dispose() => _listener.Dispose();
    }

    private sealed class RaceHost : IAsyncDisposable
    {
        private readonly IHost _app;

        private RaceHost(IHost app, RaceStore store, RaceProbe probe, string meshName)
        {
            _app = app;
            Store = store;
            Probe = probe;
            MeshName = meshName;
            Runtime = app.Services.GetRequiredService<ZLinkFrameworkRuntime>();
            Framework = app.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            Actors = app.Services.GetRequiredService<IZLinkActorManager>();
            ActorClient = app.Services.GetRequiredService<IZLinkActorClient>();
            Spots = app.Services.GetRequiredService<IZLinkSpotManager>();
            SpotClient = app.Services.GetRequiredService<IZLinkSpotClient>();
            Catalog = Runtime.GetSpotNodeRuntime(meshName).Catalog;
            NodeRid = Runtime.GetMeshNodeRuntime(meshName).Node.RoutingId;
        }

        internal string MeshName { get; }
        internal RaceStore Store { get; }
        internal RaceProbe Probe { get; }
        internal ZLinkFrameworkRuntime Runtime { get; }
        internal IZLinkFrameworkRuntime Framework { get; }
        internal IZLinkActorManager Actors { get; }
        internal IZLinkActorClient ActorClient { get; }
        internal IZLinkSpotManager Spots { get; }
        internal IZLinkSpotClient SpotClient { get; }
        internal ZLinkSpotNodeCatalog Catalog { get; }
        internal RoutingId NodeRid { get; }
        internal ZLinkFrameworkRuntimeState State => Framework.Status.State;

        internal static async Task<RaceHost> StartAsync(
            string nodeName,
            IZLinkLocationStore rawStore,
            IZLinkRelocationStore relocationStore,
            TimeSpan? pollingInterval = null,
            string? meshName = null
        )
        {
            meshName ??= RelocationClosingRaceTests.MeshName;
            var store = new RaceStore(rawStore);
            var probe = new RaceProbe();
            var builder = Host.CreateApplicationBuilder();
            builder.Services.AddSingleton(probe);
            builder.Services.AddZLinkFramework(options =>
            {
                options.DisableImplicitHandlerAutoRegistration();
                options.ApplicationVersion = 1;
                options.DefaultRequestTimeout = TimeSpan.FromSeconds(15);
                options.AddLocationStore(store);
                options.AddRelocationStore(relocationStore);
                options.ConfigureLocations().PollingInterval =
                    pollingInterval ?? TimeSpan.FromMilliseconds(10);
                var mesh = options
                    .AddRouteMesh(meshName)
                    .Listen("tcp://127.0.0.1:0")
                    .SetRoutingIdPrefix($"closing-race-{nodeName}")
                    .SetActorLimit(100)
                    .SetSpotLimit(100);
                mesh.Objects()
                    .Server()
                    .AddEntrySpot<RaceEntrySpot>()
                    .AddActorFactory<RaceActor, RaceActorFactory>(
                        EntryActorType,
                        static factory => factory.PreserveStateWith<RaceActorAdapter>()
                    )
                    .AddSpotFactory<RaceUserSpot>(
                        UserSpotType,
                        static factory =>
                            factory
                                .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                                .PreserveStateWith<RaceUserSpotAdapter>()
                    )
                    .AddSpotFactory<RacePerActorSpot>(
                        PerActorSpotType,
                        static factory =>
                            factory
                                .ExecutionMode(ZLinkUserSpotExecutionMode.PerActor)
                                .RecreateOnRelocation()
                    )
                    .AddInstanceSpotFactory<RaceInstanceSpot>(
                        InstanceSpotType,
                        static factory => factory.PreserveStateWith<RaceInstanceSpotAdapter>()
                    );
            });
            var app = builder.Build();
            await app.StartAsync();
            return new RaceHost(app, store, probe, meshName);
        }

        internal Task<bool> CloseInstanceDirectAsync(string spotId)
        {
            var context = Probe.GetInstanceContext(spotId);
            return Catalog
                .CloseAsync(spotId, context.ObjectGeneration, CancellationToken.None)
                .AsTask();
        }

        internal async Task<bool> CloseInstanceSpotAsync(string spotId)
        {
            var closeTask = Probe.PrepareInstanceClose(spotId);
            _ = await SpotClient
                .RequestToSpot(spotId, new RaceCloseInstance())
                .Timeout(Wait)
                .Async<RacePong>();
            return await (await closeTask.WaitAsync(Wait)).WaitAsync(Wait);
        }

        internal async Task<RacePong> PingMemberAsync(string actorId, string marker) =>
            await ActorClient
                .RequestToActor(actorId, new RacePing(marker))
                .Timeout(Wait)
                .Async<RacePong>();

        internal async Task JoinActorToSpotAsync(string actorId, string spotId)
        {
            var done = Probe.PrepareJoinCompleted(actorId);
            await ActorClient
                .RequestToActor(actorId, new RaceJoinSpot(spotId))
                .Timeout(Wait)
                .Async<RacePong>();
            await done.WaitAsync(Wait);
        }

        internal async Task<ActorRef> CreateActorAsync(string actorId) =>
            Assert
                .IsType<ZLinkActorCreateResult.Created>(
                    await Actors
                        .GetOrCreate(actorId, EntryActorType)
                        .InMesh(MeshName)
                        .Request(new RaceCreate(1))
                        .Timeout(Wait)
                        .Async()
                )
                .Actor;

        internal async Task<SpotRef> CreateUserSpotAsync() =>
            (await Spots.Create(UserSpotType).InMesh(MeshName).Timeout(Wait).Async()).Spot;

        internal async Task<SpotRef> CreatePerActorSpotAsync() =>
            (await Spots.Create(PerActorSpotType).InMesh(MeshName).Timeout(Wait).Async()).Spot;

        internal async Task<RaceObjectHandle> CreateObjectAsync(ObjectKind kind)
        {
            switch (kind)
            {
                case ObjectKind.Actor:
                {
                    var actorId = $"actor-{Guid.NewGuid():N}";
                    var actorRef = await CreateActorAsync(actorId);
                    return new RaceObjectHandle(
                        actorId,
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                        () => Actors.DestroyAsync(actorRef).AsTask()
                    );
                }
                case ObjectKind.UserSpot:
                {
                    var spotRef = await CreateUserSpotAsync();
                    return new RaceObjectHandle(
                        spotRef.SpotId,
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotRef.SpotId),
                        () => Spots.CloseAsync(spotRef).AsTask()
                    );
                }
                case ObjectKind.InstanceSpot:
                {
                    var spotId = $"instance-{Guid.NewGuid():N}";
                    _ = await SpotClient
                        .RequestToSpot(spotId, new RacePing("init"))
                        .InstanceSpot(InstanceSpotType)
                        .InMesh(MeshName)
                        .Timeout(Wait)
                        .Async<RacePong>();
                    return new RaceObjectHandle(
                        spotId,
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId),
                        () => CloseInstanceDirectAsync(spotId)
                    );
                }
                default:
                    throw new ArgumentOutOfRangeException(nameof(kind), kind, null);
            }
        }

        internal Task<ZLinkFrameworkRelocationResult> RelocateAsync(TimeSpan? deadline = null) =>
            Framework
                .RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        Deadline = deadline ?? TimeSpan.FromSeconds(20),
                    }
                )
                .AsTask();

        public async ValueTask DisposeAsync()
        {
            Store.Reset();
            Probe.Reset();
            using var deadline = new CancellationTokenSource(Wait);
            try
            {
                await _app.StopAsync(deadline.Token);
            }
            finally
            {
                if (_app is IAsyncDisposable disposable)
                    await disposable.DisposeAsync();
                else
                    _app.Dispose();
            }
        }
    }

    private sealed class RaceStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private ZLinkStoreKey? _closingKey;
        private TaskCompletionSource? _closingStarted;
        private TaskCompletionSource? _releaseClosing;
        private Exception? _closingFailure;
        private bool _dropClosingResponse;
        private int _failReadBackOnce;
        private int _awaitingReadBack;
        private TaskCompletionSource? _readBackObserved;

        private ZLinkStoreKey? _deleteKey;
        private TaskCompletionSource? _deleteStarted;
        private TaskCompletionSource? _releaseDelete;

        private ZLinkStoreKey? _nextWriteKey;
        private TaskCompletionSource? _nextWriteStarted;
        private TaskCompletionSource? _releaseNextWrite;

        private ZLinkStoreKey? _failReadKey;
        private Exception? _failReadError;
        private TaskCompletionSource? _memberRead;
        private TaskCompletionSource? _resumeRead;
        private ZLinkActorRuntimeState? _member;

        internal void HoldMemberRead(
            ZLinkAuthorityKey key,
            ZLinkActorRuntimeState state,
            TaskCompletionSource started,
            TaskCompletionSource resume
        )
        {
            _closingKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
            _member = state;
            _memberRead = started;
            _resumeRead = resume;
        }

        private readonly AsyncLocal<bool> _holdScanContext = new();
        private TaskCompletionSource? _scanStarted;
        private TaskCompletionSource? _releaseScan;

        internal void HoldClosingWrite(
            ZLinkAuthorityKey key,
            TaskCompletionSource started,
            TaskCompletionSource release
        )
        {
            _closingKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
            _closingStarted = started;
            _releaseClosing = release;
            _closingFailure = null;
            _dropClosingResponse = false;
        }

        internal void FailClosingWrite(
            ZLinkAuthorityKey key,
            TaskCompletionSource started,
            TaskCompletionSource release,
            Exception failure
        )
        {
            _closingKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
            _closingStarted = started;
            _releaseClosing = release;
            _closingFailure = failure;
            _dropClosingResponse = false;
        }

        internal void DropClosingWriteResponse(
            ZLinkAuthorityKey key,
            TaskCompletionSource readBackObserved,
            bool failReadBackOnce = false
        )
        {
            _closingKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
            _closingStarted = null;
            _releaseClosing = null;
            _closingFailure = null;
            _dropClosingResponse = true;
            _readBackObserved = readBackObserved;
            Volatile.Write(ref _failReadBackOnce, failReadBackOnce ? 1 : 0);
            Volatile.Write(ref _awaitingReadBack, 0);
        }

        internal void HoldDelete(
            ZLinkAuthorityKey key,
            TaskCompletionSource started,
            TaskCompletionSource release
        )
        {
            _deleteKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
            _deleteStarted = started;
            _releaseDelete = release;
        }

        internal void HoldNextWrite(
            ZLinkAuthorityKey key,
            TaskCompletionSource started,
            TaskCompletionSource release
        )
        {
            _nextWriteKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
            _nextWriteStarted = started;
            _releaseNextWrite = release;
        }

        internal void FailNextRead(ZLinkAuthorityKey key, Exception error)
        {
            _failReadKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
            _failReadError = error;
        }

        internal void ObserveScans(TaskCompletionSource scanStarted)
        {
            _scanStarted = scanStarted;
            _releaseScan = null;
        }

        internal void HoldNextScan(
            TaskCompletionSource scanStarted,
            TaskCompletionSource releaseScan
        )
        {
            _scanStarted = scanStarted;
            _releaseScan = releaseScan;
        }

        internal Task<T> RunWithScanHold<T>(
            TaskCompletionSource scanStarted,
            TaskCompletionSource releaseScan,
            Func<Task<T>> start
        )
        {
            _scanStarted = scanStarted;
            _releaseScan = releaseScan;
            _holdScanContext.Value = true;
            try
            {
                return start();
            }
            finally
            {
                _holdScanContext.Value = false;
            }
        }

        internal void Reset()
        {
            _releaseClosing?.TrySetResult();
            _releaseDelete?.TrySetResult();
            _releaseNextWrite?.TrySetResult();
            _closingKey = null;
            _closingStarted = null;
            _releaseClosing = null;
            _closingFailure = null;
            _dropClosingResponse = false;
            _readBackObserved = null;
            _deleteKey = null;
            _deleteStarted = null;
            _releaseDelete = null;
            _nextWriteKey = null;
            _nextWriteStarted = null;
            _releaseNextWrite = null;
            _failReadKey = null;
            _failReadError = null;
            _scanStarted = null;
            _releaseScan = null;
        }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (
                _closingKey == key
                && (
                    _member?.Handoff.IsSourceMigrationInProgress == true
                    || _member?.LiveActivation?.PerActorShellRelocationPlan is not null
                )
                && Interlocked.Exchange(ref _memberRead, null) is { } started
            )
            {
                started.TrySetResult();
                await _resumeRead!.Task.WaitAsync(cancellationToken);
            }
            if (
                _failReadKey == key
                && Interlocked.Exchange(ref _failReadError, null) is { } readError
            )
            {
                _failReadKey = null;
                throw readError;
            }
            if (
                _closingKey == key
                && Volatile.Read(ref _awaitingReadBack) != 0
                && _readBackObserved is { } observed
            )
            {
                Volatile.Write(ref _awaitingReadBack, 0);
                observed.TrySetResult();
                if (Interlocked.Exchange(ref _failReadBackOnce, 0) != 0)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "Closing authority read response was not received."
                    );
            }
            return await inner.ReadAsync(key, cancellationToken);
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                _closingKey is { } closingKey
                && request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .FirstOrDefault(put => put.Key == closingKey)
                    is { } put
                && IsClosingAuthorityPut(put.Bytes)
            )
            {
                if (_dropClosingResponse)
                {
                    _dropClosingResponse = false;
                    _ = await inner.WriteAsync(request, cancellationToken);
                    Volatile.Write(ref _awaitingReadBack, 1);
                    throw new TimeoutException("Closing write response was not received.");
                }
                if (_closingStarted is { } started)
                    started.TrySetResult();
                if (_releaseClosing is { } release)
                    await release.Task.WaitAsync(cancellationToken);
                if (_closingFailure is { } failure)
                    throw failure;
            }
            if (
                _nextWriteKey is { } nextWriteKey
                && request.Mutations.Any(mutation =>
                    mutation is ZLinkStoreMutation.Put put && put.Key == nextWriteKey
                )
            )
            {
                _nextWriteKey = null;
                _nextWriteStarted?.TrySetResult();
                if (_releaseNextWrite is { } release)
                    await release.Task.WaitAsync(cancellationToken);
            }
            if (
                _deleteKey is { } deleteKey
                && request.Mutations.Any(mutation =>
                    mutation is ZLinkStoreMutation.Delete removed && removed.Key == deleteKey
                )
            )
            {
                _deleteStarted?.TrySetResult();
                if (_releaseDelete is { } release)
                    await release.Task.WaitAsync(cancellationToken);
            }
            return await inner.WriteAsync(request, cancellationToken);
        }

        public async ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (_holdScanContext.Value)
            {
                _scanStarted?.TrySetResult();
                if (Interlocked.Exchange(ref _releaseScan, null) is { } release)
                    await release.Task.WaitAsync(cancellationToken);
            }
            else if (_releaseScan is null)
                _scanStarted?.TrySetResult();
            return await inner.ScanAsync(request, cancellationToken);
        }

        private static bool IsClosingAuthorityPut(ReadOnlyMemory<byte> bytes)
        {
            using var doc = JsonDocument.Parse(bytes);
            if (!doc.RootElement.TryGetProperty("payload", out var payloadElement))
                return false;
            var raw = payloadElement.GetBytesFromBase64();
            if (
                ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(raw, out var actor)
                && actor.State == ZLinkActorAuthorityState.Closing
            )
                return true;
            if (
                ZLinkUserSpotAuthorityPayloadCodec.TryDecode(raw, out var user)
                && user.State == ZLinkUserSpotAuthorityState.Closing
            )
                return true;
            if (
                ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(raw, out var instance)
                && instance.State == ZLinkInstanceSpotAuthorityState.Closing
            )
                return true;
            return false;
        }
    }

    public sealed class RaceProbe
    {
        internal System.Collections.Concurrent.ConcurrentQueue<(
            string,
            string
        )> MemberCalls { get; } = new();
        private readonly ConcurrentDictionary<string, int> _captures = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, int> _restores = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, int> _closingCallbacks = new(
            StringComparer.Ordinal
        );
        private readonly ConcurrentDictionary<string, TaskCompletionSource> _joinCompleted = new(
            StringComparer.Ordinal
        );
        private readonly ConcurrentDictionary<string, TaskCompletionSource> _captureSignals = new(
            StringComparer.Ordinal
        );
        private readonly ConcurrentDictionary<
            string,
            (TaskCompletionSource Entered, TaskCompletionSource Release, Exception? Failure)
        > _captureGates = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<
            string,
            (TaskCompletionSource Entered, TaskCompletionSource Release)
        > _closingGates = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<
            string,
            TaskCompletionSource<Task<bool>>
        > _instanceCloses = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, IZLinkInstanceSpotContext> _instanceContexts =
            new(StringComparer.Ordinal);

        internal void HoldCapture(
            string id,
            TaskCompletionSource entered,
            TaskCompletionSource release,
            Exception? failure = null
        ) => _captureGates[id] = (entered, release, failure);

        internal void HoldClosingCallback(
            string id,
            TaskCompletionSource entered,
            TaskCompletionSource release
        ) => _closingGates[id] = (entered, release);

        internal Task PrepareJoinCompleted(string actorId) =>
            (_joinCompleted[actorId] = Signal()).Task;

        internal void CompleteJoin(string actorId)
        {
            if (_joinCompleted.TryGetValue(actorId, out var done))
                done.TrySetResult();
        }

        internal Task<Task<bool>> PrepareInstanceClose(string spotId)
        {
            var pending = new TaskCompletionSource<Task<bool>>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            _instanceCloses[spotId] = pending;
            return pending.Task;
        }

        internal void RecordInstanceClose(string spotId, Task<bool> closeTask)
        {
            if (_instanceCloses.TryGetValue(spotId, out var pending))
                pending.TrySetResult(closeTask);
        }

        internal void RegisterInstanceContext(IZLinkInstanceSpotContext context) =>
            _instanceContexts[context.SpotId] = context;

        internal IZLinkInstanceSpotContext GetInstanceContext(string spotId) =>
            _instanceContexts[spotId];

        internal int CaptureCount(string id) => _captures.GetValueOrDefault(id);

        internal int RestoreCount(string id) => _restores.GetValueOrDefault(id);

        internal int ClosingCallbackCount(string id) => _closingCallbacks.GetValueOrDefault(id);

        internal Task WaitForCaptureAsync(string id) =>
            _captureSignals.GetOrAdd(id, static _ => Signal()).Task;

        internal async ValueTask OnCaptureAsync(string id, CancellationToken cancellationToken)
        {
            _captures.AddOrUpdate(id, 1, static (_, value) => value + 1);
            _captureSignals.GetOrAdd(id, static _ => Signal()).TrySetResult();
            if (_captureGates.TryGetValue(id, out var gate))
            {
                gate.Entered.TrySetResult();
                await gate.Release.Task.WaitAsync(cancellationToken);
                if (gate.Failure is { } failure)
                    throw failure;
            }
        }

        internal void OnRestore(string id) =>
            _restores.AddOrUpdate(id, 1, static (_, value) => value + 1);

        internal async ValueTask OnClosingAsync(string id, CancellationToken cancellationToken)
        {
            _closingCallbacks.AddOrUpdate(id, 1, static (_, value) => value + 1);
            if (_closingGates.TryGetValue(id, out var gate))
            {
                gate.Entered.TrySetResult();
                await gate.Release.Task.WaitAsync(cancellationToken);
            }
        }

        internal void Reset()
        {
            foreach (var gate in _captureGates.Values)
                gate.Release.TrySetResult();
            foreach (var gate in _closingGates.Values)
                gate.Release.TrySetResult();
        }
    }

    public sealed record RaceCreate(int State);

    public sealed record RaceJoinSpot(string SpotId);

    public sealed record RacePing(string Marker);

    public sealed record RaceCloseInstance;

    public sealed record RacePong(string Marker);

    public sealed class RaceActor(IZLinkActorContext context, RaceProbe probe) : IZLinkActor
    {
        internal Action? ObserveContext { get; set; }
        public IZLinkActorContext Context
        {
            get
            {
                ObserveContext?.Invoke();
                return context;
            }
        }
        internal int State { get; set; }

        public ValueTask OnJoinCompletedAsync(
            ZLinkActorJoinCompletion completion,
            CancellationToken cancellationToken
        )
        {
            probe.CompleteJoin(Context.ActorId);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class RaceActorFactory(RaceProbe probe) : IZLinkActorFactory<RaceActor>
    {
        public ValueTask<RaceActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(new RaceActor(context, probe));
    }

    public sealed class RaceActorAdapter(RaceProbe probe) : IZLinkActorRelocationAdapter<RaceActor>
    {
        public async ValueTask<byte[]> CaptureAsync(
            RaceActor actor,
            CancellationToken cancellationToken
        )
        {
            await probe.OnCaptureAsync(actor.Context.ActorId, cancellationToken);
            return BitConverter.GetBytes(actor.State);
        }

        public ValueTask RestoreAsync(
            RaceActor actor,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        )
        {
            actor.State = BitConverter.ToInt32(payload.Span);
            probe.OnRestore(actor.Context.ActorId);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class RaceEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot<RaceActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddActorPacket<RaceJoinSpotHandler, RaceActor>();
        }

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            RaceActor actor,
            ZLinkMessage createRequest,
            CancellationToken cancellationToken
        )
        {
            actor.State = createRequest.Decode<RaceCreate>().State;
            return ValueTask.FromResult(ZLinkActorCreateResponse.Accept());
        }

        public ValueTask OnJoinedActorAsync(RaceActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(RaceActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    public sealed class RaceJoinSpotHandler
        : IZLinkEntrySpotActorRequestHandler<RaceEntrySpot, RaceActor, RaceJoinSpot, RacePong>
    {
        public ValueTask<RacePong> HandleAsync(
            RaceEntrySpot spot,
            RaceActor actor,
            IZLinkMessageContext context,
            RaceJoinSpot request,
            CancellationToken cancellationToken
        )
        {
            actor.Context.JoinSpot(request.SpotId).Defer();
            return ValueTask.FromResult(new RacePong(request.SpotId));
        }
    }

    public sealed class RaceUserSpot(IZLinkSpotContext context, RaceProbe probe)
        : IZLinkSpot<RaceActor>
    {
        public IZLinkSpotContext Context { get; } = context;
        internal int State { get; set; }

        public void Configure() { }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(RaceActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(RaceActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext context,
            CancellationToken cancellationToken
        ) => probe.OnClosingAsync(Context.SpotId, cancellationToken);
    }

    public sealed class RaceUserSpotAdapter(RaceProbe probe)
        : IZLinkSpotRelocationAdapter<RaceUserSpot>
    {
        public async ValueTask<byte[]> CaptureAsync(
            RaceUserSpot spot,
            CancellationToken cancellationToken
        )
        {
            await probe.OnCaptureAsync(spot.Context.SpotId, cancellationToken);
            return BitConverter.GetBytes(spot.State);
        }

        public ValueTask RestoreAsync(
            RaceUserSpot spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        )
        {
            spot.State = BitConverter.ToInt32(payload.Span);
            probe.OnRestore(spot.Context.SpotId);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class RaceMemberHandler
        : IZLinkSpotActorRequestHandler<RacePerActorSpot, RaceActor, RacePing, RacePong>
    {
        public ValueTask<RacePong> HandleAsync(
            RacePerActorSpot spot,
            RaceActor actor,
            IZLinkMessageContext context,
            RacePing request,
            CancellationToken cancellationToken
        )
        {
            spot.Probe.MemberCalls.Enqueue((actor.Context.ActorId, request.Marker));
            return ValueTask.FromResult(new RacePong($"{spot.Context.SpotId}/{++actor.State}"));
        }
    }

    public sealed class RacePerActorSpot(IZLinkSpotContext context, RaceProbe probe)
        : IZLinkSpot<RaceActor>
    {
        internal RaceProbe Probe { get; } = probe;
        public IZLinkSpotContext Context { get; } = context;
        internal int State { get; set; }

        public void Configure() => Context.Handlers.AddActorPacket<RaceMemberHandler, RaceActor>();

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(RaceActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(RaceActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;
    }

    public sealed class RacePerActorSpotAdapter(RaceProbe probe)
        : IZLinkSpotRelocationAdapter<RacePerActorSpot>
    {
        public async ValueTask<byte[]> CaptureAsync(
            RacePerActorSpot spot,
            CancellationToken cancellationToken
        )
        {
            await probe.OnCaptureAsync(spot.Context.SpotId, cancellationToken);
            return BitConverter.GetBytes(spot.State);
        }

        public ValueTask RestoreAsync(
            RacePerActorSpot spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        )
        {
            spot.State = BitConverter.ToInt32(payload.Span);
            probe.OnRestore(spot.Context.SpotId);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class RaceInstanceSpot(IZLinkInstanceSpotContext context, RaceProbe probe)
        : IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;
        internal int State { get; set; }

        public ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            probe.RegisterInstanceContext(Context);
            return ValueTask.CompletedTask;
        }

        public void Configure()
        {
            Context.Handlers.AddPacket<RaceInstancePingHandler>();
            Context.Handlers.AddPacket<RaceInstanceCloseHandler>();
        }

        public ValueTask OnClosingAsync(
            ZLinkSpotClosingContext context,
            CancellationToken cancellationToken
        ) => probe.OnClosingAsync(Context.SpotId, cancellationToken);
    }

    public sealed class RaceInstanceCloseHandler(RaceProbe probe)
        : IZLinkSpotRequestHandler<RaceInstanceSpot, RaceCloseInstance, RacePong>
    {
        public ValueTask<RacePong> HandleAsync(
            RaceInstanceSpot spot,
            IZLinkMessageContext context,
            RaceCloseInstance request,
            CancellationToken cancellationToken
        )
        {
            probe.RecordInstanceClose(spot.Context.SpotId, spot.Context.CloseAsync().AsTask());
            return ValueTask.FromResult(new RacePong("closing"));
        }
    }

    public sealed class RaceInstancePingHandler
        : IZLinkSpotRequestHandler<RaceInstanceSpot, RacePing, RacePong>
    {
        public ValueTask<RacePong> HandleAsync(
            RaceInstanceSpot spot,
            IZLinkMessageContext context,
            RacePing request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new RacePong(request.Marker));
    }

    public sealed class RaceInstanceSpotAdapter(RaceProbe probe)
        : IZLinkSpotRelocationAdapter<RaceInstanceSpot>
    {
        public async ValueTask<byte[]> CaptureAsync(
            RaceInstanceSpot spot,
            CancellationToken cancellationToken
        )
        {
            await probe.OnCaptureAsync(spot.Context.SpotId, cancellationToken);
            return BitConverter.GetBytes(spot.State);
        }

        public ValueTask RestoreAsync(
            RaceInstanceSpot spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        )
        {
            spot.State = BitConverter.ToInt32(payload.Span);
            probe.OnRestore(spot.Context.SpotId);
            return ValueTask.CompletedTask;
        }
    }
}
