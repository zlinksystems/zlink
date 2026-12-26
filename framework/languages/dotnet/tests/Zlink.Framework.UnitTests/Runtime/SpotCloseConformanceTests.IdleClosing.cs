using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class SpotCloseConformanceTests
{
    [Fact]
    public async Task Idle_closing_Instance_Spot_reincarnates_local_request_in_new_generation()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: TimeSpan.FromMilliseconds(50)
        );
        var spotId = $"idle-closing-local-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        ZLinkSpotCloseReason? closingReason = null;
        var closingGenerations = new ConcurrentQueue<ulong>();
        host.State.OnInstanceClosing = closingGenerations.Enqueue;
        host.State.OnInstanceClosingContext = context => closingReason = context.Reason;

        var first = await host.RequestInstanceAsync(spotId, "initial");
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        try
        {
            Assert.Equal(ZLinkSpotCloseReason.IdleEvicted, closingReason);
            Assert.Equal("Closing", await host.AuthorityAsync(spotId));

            var pending = host.RequestInstanceAsync(spotId, "during-idle-closing");
            Assert.False(pending.IsCompleted);

            var authority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await host
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                )
                .Snapshot;
            var closing = await host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Catalog.TryGetInstanceActivationAsync(
                    spotId,
                    SpotCloseHost.InstanceType,
                    authority.ObjectGeneration
                );
            Assert.NotNull(closing);
            using var observeDeadline = new CancellationTokenSource(Wait);
            await ObserveOwnerAcceptanceAsync(closing, observeDeadline.Token);

            host.State.ReleaseOnClosing.TrySetResult();
            var reply = await pending.WaitAsync(Wait);
            Assert.Equal("during-idle-closing", reply.Marker);
            Assert.NotEqual(first.Generation, reply.Generation);
            Assert.True(reply.Generation > first.Generation);
            Assert.Equal(1, closingGenerations.Count(generation => generation == first.Generation));
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
        }
    }

    [Fact]
    public async Task Idle_closing_Instance_Spot_reincarnates_remote_request_in_new_generation()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: TimeSpan.FromMilliseconds(50)
        );
        await using var source = await StartPeerAsync(host, registerInstanceFactory: false);
        var spotId = $"idle-closing-remote-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        ZLinkSpotCloseReason? closingReason = null;
        var closingGenerations = new ConcurrentQueue<ulong>();
        host.State.OnInstanceClosing = closingGenerations.Enqueue;
        host.State.OnInstanceClosingContext = context => closingReason = context.Reason;

        var first = await source.RequestInstanceAsync(spotId, "initial");
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        try
        {
            Assert.Equal(ZLinkSpotCloseReason.IdleEvicted, closingReason);
            Assert.Equal("Closing", await host.AuthorityAsync(spotId));

            var pending = source.RequestInstanceAsync(spotId, "during-idle-closing");
            Assert.False(pending.IsCompleted);

            var authority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await host
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                )
                .Snapshot;
            var closing = await host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Catalog.TryGetInstanceActivationAsync(
                    spotId,
                    SpotCloseHost.InstanceType,
                    authority.ObjectGeneration
                );
            Assert.NotNull(closing);
            using var observeDeadline = new CancellationTokenSource(Wait);
            await ObserveOwnerAcceptanceAsync(closing, observeDeadline.Token);

            host.State.ReleaseOnClosing.TrySetResult();
            var reply = await pending.WaitAsync(Wait);
            Assert.Equal("during-idle-closing", reply.Marker);
            Assert.NotEqual(first.Generation, reply.Generation);
            Assert.True(reply.Generation > first.Generation);
            Assert.Equal(1, closingGenerations.Count(generation => generation == first.Generation));
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
        }
    }

    [Theory]
    [InlineData("Draining", ZLinkFrameworkErrorKind.ShuttingDown)]
    [InlineData("Relocating", ZLinkFrameworkErrorKind.Unavailable)]
    public async Task Idle_closing_Instance_Spot_rejects_request_during_drain_or_relocation(
        string hostMode,
        ZLinkFrameworkErrorKind expectedKind
    )
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: TimeSpan.FromMilliseconds(50)
        );
        var spotId = $"idle-closing-drain-{hostMode}-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;

        _ = await host.RequestInstanceAsync(spotId, "initial");
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        try
        {
            Assert.Equal("Closing", await host.AuthorityAsync(spotId));
            var authority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await host
                        .Runtime.Registration.Locations.ResolveStore()!
                        .ReadAuthorityAsync(ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId))
                )
                .Snapshot;
            var closing = await host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Catalog.TryGetInstanceActivationAsync(
                    spotId,
                    SpotCloseHost.InstanceType,
                    authority.ObjectGeneration
                );
            Assert.NotNull(closing);

            var pending = host.RequestInstanceAsync(spotId, "during-drain");
            using var observeDeadline = new CancellationTokenSource(Wait);
            await ObserveOwnerAcceptanceAsync(closing, observeDeadline.Token);
            host.Runtime.DrainAdmission.BeginDrain(
                hostMode == "Draining" ? ZLinkDrainOwner.Shutdown : ZLinkDrainOwner.Relocation
            );
            host.State.ReleaseOnClosing.TrySetResult();

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                pending.WaitAsync(Wait)
            );
            Assert.Equal(expectedKind, failure.Kind);
            Assert.Equal("Missing", await host.AuthorityAsync(spotId));
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
        }
    }

    [Fact]
    public async Task Idle_closing_Instance_Spot_without_intent_returns_NotFound_and_deletes_authority()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: TimeSpan.FromMilliseconds(50)
        );
        var spotId = $"idle-closing-no-intent-{Guid.NewGuid():N}";
        host.State.HoldOnClosing = true;
        ZLinkSpotCloseReason? closingReason = null;
        host.State.OnInstanceClosingContext = context => closingReason = context.Reason;

        _ = await host.RequestInstanceAsync(spotId, "initial");
        await host.State.OnClosingEntered.Task.WaitAsync(Wait);
        try
        {
            Assert.Equal(ZLinkSpotCloseReason.IdleEvicted, closingReason);
            Assert.Equal("Closing", await host.AuthorityAsync(spotId));

            var withoutIntent = Assert.IsType<ZLinkFrameworkException>(
                await host.RequestAsync(spotId)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, withoutIntent.Kind);

            host.State.ReleaseOnClosing.TrySetResult();
            using var deadline = new CancellationTokenSource(Wait);
            while (await host.AuthorityAsync(spotId) != "Missing")
            {
                deadline.Token.ThrowIfCancellationRequested();
                await Task.Delay(10, deadline.Token);
            }
            Assert.Equal(1, host.State.OnClosingCalls);
        }
        finally
        {
            host.State.ReleaseOnClosing.TrySetResult();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Instance_intent_arriving_while_idle_close_authority_delete_is_held_succeeds_in_new_generation(
        bool remote
    )
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: TimeSpan.FromMilliseconds(50)
        );
        var sourceStore = remote ? new SpotCloseFaultStore(host.Store.Inner) : null;
        await using var source = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false, sharedStore: sourceStore)
            : null;
        var caller = source ?? host;
        var spotId = $"idle-closing-delete-held-{remote}-{Guid.NewGuid():N}";
        host.Store.HoldAuthorityDeleteFor = spotId;

        var first = await caller.RequestInstanceAsync(spotId, "initial");
        await host.Store.AuthorityDeleteHeld.Task.WaitAsync(Wait);
        try
        {
            Assert.Equal("Closing", await host.AuthorityAsync(spotId));
            var closingReads = 0;
            var requiredReads = remote ? 2 : 3;
            var reReadObserved = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            caller.Store.AfterRead = (readKey, readResult) =>
            {
                if (
                    readKey.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    && readKey.Value.EndsWith("\0" + spotId, StringComparison.Ordinal)
                    && IsClosingInstanceAuthorityRead(readResult)
                    && Interlocked.Increment(ref closingReads) >= requiredReads
                )
                    reReadObserved.TrySetResult();
                return Task.CompletedTask;
            };
            var pending = caller.RequestInstanceAsync(spotId, "during-delete-held");
            await reReadObserved.Task.WaitAsync(Wait);
            caller.Store.AfterRead = null;
            Assert.False(pending.IsCompleted);
            Assert.True(Volatile.Read(ref closingReads) >= requiredReads);
            host.Store.ReleaseAuthorityDelete.TrySetResult();

            var reply = await pending.WaitAsync(Wait);
            Assert.Equal("during-delete-held", reply.Marker);
            Assert.True(reply.Generation > first.Generation);
        }
        finally
        {
            caller.Store.AfterRead = null;
            host.Store.ReleaseAuthorityDelete.TrySetResult();
        }
    }

    [Fact]
    public async Task Idle_closing_Instance_Spot_reports_authority_delete_failure_to_ErrorSink()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: TimeSpan.FromMilliseconds(50)
        );
        var reported = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Runtime.ErrorSink.UnhandledCallbackException += exception =>
        {
            if (
                exception is ZLinkFrameworkException frameworkError
                && frameworkError.Kind == ZLinkFrameworkErrorKind.Unavailable
                && frameworkError.Message.Contains(
                    "Closing-to-deleted authority exchange failed",
                    StringComparison.Ordinal
                )
            )
                reported.TrySetResult(exception);
        };
        var spotId = $"idle-closing-delete-fail-{Guid.NewGuid():N}";
        host.Store.ConflictDeletesFor = spotId;

        _ = await host.RequestInstanceAsync(spotId, "initial");
        var failure = await reported.Task.WaitAsync(Wait);
        Assert.IsType<ZLinkFrameworkException>(failure);
        Assert.Equal("Closing", await host.AuthorityAsync(spotId));

        var followUpClosingReads = 0;
        host.Store.AfterRead = (readKey, readResult) =>
        {
            if (
                readKey.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && readKey.Value.EndsWith("\0" + spotId, StringComparison.Ordinal)
                && IsClosingInstanceAuthorityRead(readResult)
            )
                Interlocked.Increment(ref followUpClosingReads);
            return Task.CompletedTask;
        };
        try
        {
            var followUp = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                host.RequestInstanceAsync(
                    spotId,
                    "after-delete-failure",
                    timeout: TimeSpan.FromMilliseconds(250)
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, followUp.Kind);
            Assert.True(Volatile.Read(ref followUpClosingReads) >= 1);
        }
        finally
        {
            host.Store.AfterRead = null;
        }
    }

    [Fact]
    public async Task Idle_closing_Instance_Spot_aborted_before_Closing_commit_keeps_same_generation()
    {
        await using var host = await SpotCloseHost.StartAsync(
            instanceSpotIdleTimeout: TimeSpan.FromMilliseconds(250)
        );
        var spotId = $"idle-closing-pre-commit-abort-{Guid.NewGuid():N}";
        host.Store.OnlyInstanceReadyToClosingPut = true;
        host.Store.HoldNextPutFor = spotId;
        host.Store.ConflictPutsFor = spotId;
        try
        {
            var first = await host.RequestInstanceAsync(spotId, "initial");
            var activation = await host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Catalog.TryGetInstanceActivationAsync(
                    spotId,
                    SpotCloseHost.InstanceType,
                    first.Generation
                );
            Assert.NotNull(activation);

            await host.Store.PutHeld.Task.WaitAsync(Wait);
            Assert.Equal("Ready", await host.AuthorityAsync(spotId));

            var pending = host.RequestInstanceAsync(spotId, "during-pre-commit");
            using var observeDeadline = new CancellationTokenSource(Wait);
            await ObserveOwnerAcceptanceAsync(activation, observeDeadline.Token);
            Assert.False(pending.IsCompleted);
            host.Store.ReleasePut.TrySetResult();

            var reply = await pending.WaitAsync(Wait);
            Assert.Equal("during-pre-commit", reply.Marker);
            Assert.Equal(first.Generation, reply.Generation);
            Assert.Null(host.Store.HoldNextPutFor);
            Assert.Null(host.Store.ConflictPutsFor);
            Assert.Equal(0, host.State.OnClosingCalls);
            Assert.Equal("Ready", await host.AuthorityAsync(spotId));
        }
        finally
        {
            host.Store.ReleasePut.TrySetResult();
        }
    }

    private static bool IsClosingInstanceAuthorityRead(ZLinkStoreReadResult result) =>
        result is ZLinkStoreReadResult.Found found
        && SpotCloseFaultStore.IsInstanceAuthorityState(
            found.Value.Bytes,
            ZLinkInstanceSpotAuthorityState.Closing
        );
}
