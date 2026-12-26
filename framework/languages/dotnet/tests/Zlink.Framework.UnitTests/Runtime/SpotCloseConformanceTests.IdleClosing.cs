using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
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
            await ObserveOwnerAcceptanceAsync(closing).WaitAsync(Wait);

            host.State.ReleaseOnClosing.TrySetResult();
            var reply = await pending.WaitAsync(Wait);
            Assert.Equal("during-idle-closing", reply.Marker);
            Assert.NotEqual(first.Generation, reply.Generation);
            Assert.True(reply.Generation > first.Generation);
            Assert.Equal(1, host.State.OnClosingCalls);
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
            await ObserveOwnerAcceptanceAsync(closing).WaitAsync(Wait);

            host.State.ReleaseOnClosing.TrySetResult();
            var reply = await pending.WaitAsync(Wait);
            Assert.Equal("during-idle-closing", reply.Marker);
            Assert.NotEqual(first.Generation, reply.Generation);
            Assert.True(reply.Generation > first.Generation);
            Assert.Equal(1, host.State.OnClosingCalls);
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
            await ObserveOwnerAcceptanceAsync(closing).WaitAsync(Wait);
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
        await using var source = remote
            ? await StartPeerAsync(host, registerInstanceFactory: false)
            : null;
        var caller = source ?? host;
        var spotId = $"idle-closing-delete-held-{remote}-{Guid.NewGuid():N}";
        host.Store.HoldAuthorityDeleteFor = spotId;

        var first = await caller.RequestInstanceAsync(spotId, "initial");
        await host.Store.AuthorityDeleteHeld.Task.WaitAsync(Wait);
        try
        {
            Assert.Equal("Closing", await host.AuthorityAsync(spotId));
            var readObserved = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            host.Store.BeforeRead = readKey =>
            {
                if (
                    readKey.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    && readKey.Value.EndsWith("\0" + spotId, StringComparison.Ordinal)
                )
                    readObserved.TrySetResult();
                return Task.CompletedTask;
            };
            var pending = caller.RequestInstanceAsync(spotId, "during-delete-held");
            await readObserved.Task.WaitAsync(Wait);
            host.Store.BeforeRead = null;
            Assert.False(pending.IsCompleted);
            host.Store.ReleaseAuthorityDelete.TrySetResult();

            var reply = await pending.WaitAsync(Wait);
            Assert.Equal("during-delete-held", reply.Marker);
            Assert.True(reply.Generation > first.Generation);
        }
        finally
        {
            host.Store.BeforeRead = null;
            host.Store.ReleaseAuthorityDelete.TrySetResult();
        }
    }
}
