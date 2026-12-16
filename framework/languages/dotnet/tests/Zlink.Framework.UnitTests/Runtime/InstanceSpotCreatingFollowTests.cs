using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class InstanceSpotCreatingFollowTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task Instance_send_reaches_ready_owner_after_activation_deadline(bool selectMesh) =>
        SendWhileCreatingAsync(selectMesh, forceStop: null);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task Instance_send_waiting_for_creating_ends_when_source_stops(bool forceStop) =>
        SendWhileCreatingAsync(selectMesh: true, forceStop);

    private static async Task SendWhileCreatingAsync(bool selectMesh, bool? forceStop)
    {
        const string spotId = "instance-spot-send-creating-deadline";
        const string marker = "after-activation-deadline";
        var time = new ManualTimeProvider();
        var store = new SpotCloseFaultStore(new ZLinkInMemoryProviderLocationStore(time));
        await using var host = await SpotCloseHost.StartAsync(store, timeProvider: time);
        using var watchdog = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var timeout = TimeSpan.FromMilliseconds(150);
        var registration = host.Runtime.Registration;
        if (selectMesh)
            registration.SpotNodes[SpotCloseHost.MeshName].DefaultRequestTimeout = timeout;
        else
            registration.DefaultRequestTimeout = timeout;

        var initializing = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseInitialization = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var polledAfterDeadline = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.State.StoredMarker = "initial";
        host.State.OnReinitialize = async _ =>
        {
            initializing.TrySetResult();
            await releaseInitialization.Task;
        };

        var originalAttempt = host.RequestInstanceAsync(spotId);
        Task? stop = null;
        var releaseRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseScan = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        try
        {
            await initializing.Task.WaitAsync(watchdog.Token);
            Assert.Equal("Creating", await host.AuthorityAsync(spotId));
            var descriptor = Assert.Single(
                await host
                    .Runtime.Services.GetRequiredService<ZLinkStoreLocationResolvers>()
                    .ListLiveMeshNodesAsync(SpotCloseHost.MeshName)
            );
            var targetKey = ZLinkProviderLocationRepository.MeshKey(
                descriptor.MeshName,
                descriptor.Rid
            );
            var hidePendingTarget = new AsyncLocal<bool>();
            var expiringRequest = new AsyncLocal<bool>();
            var creatingScans = 0;
            store.FilterScanPage = async page =>
            {
                if (!hidePendingTarget.Value || !page.Items.Any(item => item.Key == targetKey))
                    return page;

                // Keep the initializing owner hidden from the caller's Creating lookup.
                // The owner's own lease and authority remain available for its Ready commit.
                if (Interlocked.Increment(ref creatingScans) == 1)
                    time.Advance(timeout + TimeSpan.FromMilliseconds(1));
                else if (!expiringRequest.Value)
                {
                    polledAfterDeadline.TrySetResult();
                    if (forceStop is null)
                        await releaseScan.Task;
                }

                return page with
                {
                    Items = page.Items.Where(item => item.Key != targetKey).ToArray(),
                };
            };

            var send = host
                .Runtime.Services.GetRequiredService<IZLinkSpotClient>()
                .SendToSpot(spotId, new SpotCloseProbeSignal(marker))
                .InstanceSpot(SpotCloseHost.InstanceType);
            if (selectMesh)
                send.InMesh(SpotCloseHost.MeshName);

            hidePendingTarget.Value = true;
            var pending = send.Async().AsTask();
            hidePendingTarget.Value = false;
            var first = await Task.WhenAny(pending, polledAfterDeadline.Task)
                .WaitAsync(watchdog.Token);
            if (first == pending)
                await pending;
            Assert.False(pending.IsCompleted);
            Assert.Equal("Creating", await host.AuthorityAsync(spotId));

            if (forceStop is { } forced)
            {
                if (forced)
                {
                    var readEntered = new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                    var authorityKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                    );
                    store.BeforeRead = key =>
                    {
                        if (!hidePendingTarget.Value || key != authorityKey)
                            return Task.CompletedTask;
                        readEntered.TrySetResult();
                        return releaseRead.Task;
                    };
                    await readEntered.Task.WaitAsync(watchdog.Token);
                }

                stop = forced
                    ? host.Runtime.ForceStopAsync(CancellationToken.None).AsTask()
                    : host.Runtime.StopAsync(CancellationToken.None).AsTask();
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    pending.WaitAsync(watchdog.Token)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
                if (forced)
                    Assert.IsAssignableFrom<OperationCanceledException>(failure.InnerException);
                Assert.DoesNotContain(marker, host.State.InstanceHandlerMarkers);
                return;
            }

            var expiringAuthority = ZLinkProviderLocationRepository.AuthorityMetaKey(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
            );
            var expiredRequest = 0;
            store.BeforeRead = key =>
            {
                if (
                    expiringRequest.Value
                    && key == expiringAuthority
                    && Interlocked.Exchange(ref expiredRequest, 1) == 0
                )
                    time.Advance(timeout + TimeSpan.FromMilliseconds(1));
                return Task.CompletedTask;
            };
            hidePendingTarget.Value = true;
            expiringRequest.Value = true;
            var request = host.RequestInstanceAsync(spotId, "request-deadline", timeout);
            expiringRequest.Value = false;
            hidePendingTarget.Value = false;
            var expired = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                request.WaitAsync(watchdog.Token)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, expired.Kind);
            Assert.Equal("Creating", await host.AuthorityAsync(spotId));
            Assert.False(pending.IsCompleted);

            store.BeforeRead = null;
            store.FilterScanPage = null;
            releaseScan.TrySetResult();
            releaseInitialization.SetResult();
            var original = await originalAttempt.WaitAsync(watchdog.Token);
            Assert.Equal("Ready", await host.AuthorityAsync(spotId));
            await pending.WaitAsync(watchdog.Token);
            while (!host.State.InstanceHandlerMarkers.Contains(marker))
                await Task.Delay(TimeSpan.FromMilliseconds(10), watchdog.Token);
            Assert.Equal(original.Generation, Assert.Single(host.State.InitializedGenerations));
        }
        finally
        {
            releaseRead.TrySetResult();
            releaseScan.TrySetResult();
            releaseInitialization.TrySetResult();
            if (stop is not null)
            {
                await stop.WaitAsync(watchdog.Token);
                _ = await Record.ExceptionAsync(() => originalAttempt);
            }
        }
    }

    [Fact]
    public async Task Instance_intent_waits_for_creating_only_until_its_original_deadline()
    {
        const string spotId = "instance-spot-creating-deadline";
        await using var target = await SpotCloseHost.StartAsync();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var initializing = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseInitialization = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        target.State.StoredMarker = "initial";
        var initializationCalls = 0;
        target.State.OnReinitialize = async _ =>
        {
            if (Interlocked.Increment(ref initializationCalls) == 1)
            {
                initializing.TrySetResult();
                await releaseInitialization.Task;
            }
        };

        try
        {
            var originalAttempt = target.RequestInstanceAsync(spotId);
            await initializing.Task.WaitAsync(deadline.Token);
            await using var source = await SpotCloseHost.StartAsync(target.Store);
            await Task.WhenAll(
                target.WaitForPeerAsync(source, deadline.Token),
                source.WaitForPeerAsync(target, deadline.Token)
            );
            var initializationsOnTarget = target.State.InitializedGenerations.Count;
            for (var index = 0; index < 3; index++)
            {
                _ = await source.RequestInstanceAsync($"deadline-placement-cursor-{index}");
                if (target.State.InitializedGenerations.Count > initializationsOnTarget)
                    break;
            }
            Assert.True(target.State.InitializedGenerations.Count > initializationsOnTarget);

            var sourceAuthorityRead = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            source.Store.BeforeRead = key =>
            {
                if (key.Value.EndsWith("\0" + spotId, StringComparison.Ordinal))
                    sourceAuthorityRead.TrySetResult();
                return Task.CompletedTask;
            };
            var timedRequest = source.RequestInstanceAsync(
                spotId,
                "deadline",
                TimeSpan.FromMilliseconds(150)
            );
            await sourceAuthorityRead.Task.WaitAsync(deadline.Token);
            var failure =
                await Assert.ThrowsAsync<Zlink.Framework.Contracts.Errors.ZLinkFrameworkException>(
                    () =>
                        timedRequest
                );
            Assert.Equal(
                Zlink.Framework.Contracts.Errors.ZLinkFrameworkErrorKind.DeadlineExceeded,
                failure.Kind
            );
            Assert.Equal("Creating", await target.AuthorityAsync(spotId));

            releaseInitialization.TrySetResult();
            _ = await originalAttempt.WaitAsync(deadline.Token);
        }
        finally
        {
            releaseInitialization.TrySetResult();
        }
    }

    [Fact]
    public async Task Instance_intent_waits_for_the_creating_activation_on_another_server()
    {
        const string spotId = "instance-spot-creating-follow";
        await using var target = await SpotCloseHost.StartAsync();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var initializing = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseInitialization = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        target.State.StoredMarker = "initial";
        var initializationCalls = 0;
        target.State.OnReinitialize = async _ =>
        {
            if (Interlocked.Increment(ref initializationCalls) == 1)
            {
                initializing.TrySetResult();
                await releaseInitialization.Task;
            }
        };

        try
        {
            var originalAttempt = target.RequestInstanceAsync(spotId);
            await initializing.Task.WaitAsync(deadline.Token);
            Assert.Equal("Creating", await target.AuthorityAsync(spotId));

            await using var source = await SpotCloseHost.StartAsync(target.Store);
            await Task.WhenAll(
                target.WaitForPeerAsync(source, deadline.Token),
                source.WaitForPeerAsync(target, deadline.Token)
            );
            var initializationsOnTarget = target.State.InitializedGenerations.Count;
            for (var index = 0; index < 3; index++)
            {
                _ = await source.RequestInstanceAsync($"placement-cursor-{index}");
                if (target.State.InitializedGenerations.Count > initializationsOnTarget)
                    break;
            }
            Assert.True(target.State.InitializedGenerations.Count > initializationsOnTarget);

            var sourceAuthorityRead = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            source.Store.BeforeRead = key =>
            {
                if (key.Value.EndsWith("\0" + spotId, StringComparison.Ordinal))
                    sourceAuthorityRead.TrySetResult();
                return Task.CompletedTask;
            };
            var concurrentRequest = source.RequestInstanceAsync(spotId, "same-attempt");
            await sourceAuthorityRead.Task.WaitAsync(deadline.Token);
            var resultWhileCreationIsHeld = await Task.WhenAny(
                concurrentRequest,
                Task.Delay(TimeSpan.FromMilliseconds(250), deadline.Token)
            );
            if (ReferenceEquals(resultWhileCreationIsHeld, concurrentRequest))
            {
                var failure = await Record.ExceptionAsync(() => concurrentRequest);
                Assert.Fail(
                    $"Instance intent completed before the observed Creating attempt was released: kind={(failure as Zlink.Framework.Contracts.Errors.ZLinkFrameworkException)?.Kind}; failure={failure}"
                );
            }

            releaseInitialization.TrySetResult();
            var original = await originalAttempt.WaitAsync(deadline.Token);
            var followed = await concurrentRequest.WaitAsync(deadline.Token);
            Assert.Equal(original.Generation, followed.Generation);
            Assert.Equal("same-attempt", followed.Marker);
            Assert.Equal(2, target.State.InitializedGenerations.Count);
        }
        finally
        {
            releaseInitialization.TrySetResult();
        }
    }
}
