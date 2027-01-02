using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.ActorRecreateAfterLeaseLoss;

/// <summary>
/// Location runtime §6.1 lets a creation release the authority of an expired owner once the
/// release wait has elapsed. The new Actor must serve requests whether this process cleaned up
/// its own discarded Actor before that creation or not.
/// </summary>
public sealed class ActorRecreateAfterLeaseLossTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Actor_recreated_after_lease_loss_serves_requests(bool cleanupFirst)
    {
        await using var host = await RecreateHost.StartAsync();
        await host.LoseLeaseAndReclaimAsync();
        await host.BeginReleaseWaitAsync();
        await host.PassReleaseWaitAsync(cleanupFirst);

        var created = Assert.IsType<ZLinkActorCreateResult.Created>(await host.GetOrCreateAsync());

        Assert.Equal(2UL, created.Actor.ObjectGeneration);
        Assert.Equal(2, host.Factory.Created);
        Assert.Equal(new RecreateReply(2, 1), await host.RequestAsync());
        // The next heartbeat may still clean up the discarded Actor.
        await host.RenewAsync();
        Assert.Equal(new RecreateReply(2, 2), await host.RequestAsync());
    }

    [Fact]
    public async Task Actor_recreated_after_lease_loss_can_be_destroyed_and_created_again()
    {
        await using var host = await RecreateHost.StartAsync();
        await host.LoseLeaseAndReclaimAsync();
        await host.BeginReleaseWaitAsync();
        await host.PassReleaseWaitAsync(cleanupFirst: false);
        var recreated = Assert.IsType<ZLinkActorCreateResult.Created>(
            await host.GetOrCreateAsync()
        );

        Assert.True(await host.Actors.DestroyAsync(recreated.Actor));

        var created = Assert.IsType<ZLinkActorCreateResult.Created>(await host.GetOrCreateAsync());
        Assert.Equal(3UL, created.Actor.ObjectGeneration);
        Assert.Equal(new RecreateReply(3, 1), await host.RequestAsync());
    }

    /// <summary>
    /// Location runtime §7: the Store records Ready and Created together, so whatever happens to
    /// the owner lease after that write cannot keep the created Actor closed.
    /// </summary>
    [Fact]
    public async Task Actor_created_while_admission_closes_serves_requests_after_the_renewal()
    {
        await using var host = await RecreateHost.StartAsync(createActor: false);
        host.Store.AfterCreationCommit = () =>
        {
            host.CloseAdmission();
            return Task.CompletedTask;
        };

        var created = Assert.IsType<ZLinkActorCreateResult.Created>(await host.GetOrCreateAsync());
        Assert.Equal(1UL, created.Actor.ObjectGeneration);
        Assert.False(host.IsAdmissionOpen);
        await host.RenewAsync();

        Assert.True(host.IsAdmissionOpen);
        Assert.Equal(new RecreateReply(1, 1), await host.RequestAsync());
    }

    [Fact]
    public async Task Actor_created_while_its_owner_token_changes_can_be_recreated()
    {
        await using var host = await RecreateHost.StartAsync(createActor: false);
        host.Store.AfterCreationCommit = host.LoseLeaseAndReclaimAsync;

        Assert.IsType<ZLinkActorCreateResult.Created>(await host.GetOrCreateAsync());
        // The lease that owned this Actor ended, so it belongs to the discarded ones.
        var discarded = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await host.RequestAsync()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, discarded.Kind);
        Assert.False(host.HasLocalActor);
        await host.BeginReleaseWaitAsync();
        await host.PassReleaseWaitAsync(cleanupFirst: false);

        var created = Assert.IsType<ZLinkActorCreateResult.Created>(await host.GetOrCreateAsync());
        Assert.Equal(2UL, created.Actor.ObjectGeneration);
        Assert.Equal(new RecreateReply(2, 1), await host.RequestAsync());
    }

    /// <summary>
    /// The lease ends while the application decides, and the same ID is created again before that
    /// decision arrives. Rejecting the ended Actor must not remove the later one.
    /// </summary>
    [Fact]
    public async Task Rejecting_an_ended_creation_keeps_the_actor_created_after_it()
    {
        await using var host = await RecreateHost.StartAsync(createActor: false);
        var later = new TaskCompletionSource<ZLinkActorCreateResult>();
        host.Factory.OnCreate = async () =>
        {
            try
            {
                await host.LoseLeaseAndReclaimAsync();
                // §6.1: a reservation of an ended lease is released without a wait.
                later.SetResult(await host.GetOrCreateAsync());
            }
            catch (Exception failure)
            {
                later.SetException(failure);
            }
            return false;
        };

        _ = await Record.ExceptionAsync(async () => await host.GetOrCreateAsync());

        var created = Assert.IsType<ZLinkActorCreateResult.Created>(await later.Task);
        Assert.Equal(2UL, created.Actor.ObjectGeneration);
        Assert.Equal(new RecreateReply(2, 1), await host.RequestAsync());
    }

    [Fact]
    public async Task Blocked_creation_callback_does_not_prevent_recreation_after_lease_loss_and_late_accept_does_not_touch_new_generation()
    {
        await using var host = await RecreateHost.StartAsync(createActor: false);
        var firstEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFirst = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var calls = 0;
        host.Factory.OnFactoryCreate = async () =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task;
            }
        };

        try
        {
            var firstCreate = host.GetOrCreateAsync();
            await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await host.LoseLeaseAndReclaimAsync(drainLocalExecutions: false)
                .WaitAsync(TimeSpan.FromSeconds(10));

            // While the first generation's factory is still blocked, the second generation succeeds.
            var secondCreate = Assert.IsType<ZLinkActorCreateResult.Created>(
                await host.GetOrCreateAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10))
            );
            Assert.Equal(2UL, secondCreate.Actor.ObjectGeneration);
            // The first factory is still blocked before constructing an instance, so the second
            // generation constructs instance #1.
            Assert.Equal(
                new RecreateReply(1, 1),
                await host.RequestAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10))
            );
            Assert.Equal(0, host.LocalDiscardSlotCount);

            // Late completion of the blocked first factory must not touch the second generation.
            releaseFirst.TrySetResult();
            _ = await Record.ExceptionAsync(async () =>
                await firstCreate.AsTask().WaitAsync(TimeSpan.FromSeconds(10))
            );
            Assert.Equal(
                new RecreateReply(1, 2),
                await host.RequestAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10))
            );
            Assert.Equal(0, host.LocalDiscardSlotCount);
        }
        finally
        {
            releaseFirst.TrySetResult();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Term_change_between_pending_and_registration_discards_old_preparation(
        bool instance
    )
    {
        await using var host = await RecreateHost.StartAsync(createActor: false);
        var catalog = host.Catalog;
        var added = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        catalog.BeforeLeaseRegistrationForTest = () =>
        {
            added.TrySetResult();
            return resume.Task;
        };
        async Task Prepare(ulong generation)
        {
            var prepared = instance
                ? await catalog.PrepareInstanceReservedAsync(
                    "lease-instance",
                    RecreateHost.SpotId,
                    generation,
                    1,
                    CancellationToken.None
                )
                : await catalog.PrepareReservedAsync(
                    typeof(RecreateSpot),
                    RecreateHost.SpotId,
                    generation,
                    1,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                );
            await catalog.DiscardReservedAsync(prepared);
        }
        var old = Prepare(1);
        try
        {
            await added.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await host.LoseLeaseAndReclaimAsync(drainLocalExecutions: false);
        }
        finally
        {
            catalog.BeforeLeaseRegistrationForTest = null;
            resume.TrySetResult();
        }
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            old.WaitAsync(TimeSpan.FromSeconds(10))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        await Prepare(2).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(0, host.LocalDiscardSlotCount);
    }

    [Fact]
    public async Task Registration_survives_notification_for_its_own_term()
    {
        await using var host = await RecreateHost.StartAsync(createActor: false);
        var locations = host.Locations;
        var previous = locations.CurrentTerm;
        var calls = 0;
        IDisposable? registration = null;
        locations.BeforeTermNotification = term =>
        {
            if (term == previous)
                return;
            locations.BeforeTermNotification = null;
            registration = locations.TryRegisterLeaseLoss(
                term,
                new ZLinkAuthorityKey("current-spot"),
                slot =>
                {
                    slot.Dispose();
                    Interlocked.Increment(ref calls);
                }
            );
        };

        try
        {
            await host.LoseLeaseAndReclaimAsync();
            Assert.NotNull(registration);
            Assert.Equal(0, calls);
            await host.LoseLeaseAndReclaimAsync();
            Assert.Equal(1, calls);
        }
        finally
        {
            locations.BeforeTermNotification = null;
            registration?.Dispose();
        }
    }

    [Fact]
    public async Task Consecutive_terms_discard_only_their_own_registrations_even_on_failure()
    {
        await using var host = await RecreateHost.StartAsync(createActor: false);
        var key = new ZLinkAuthorityKey("same-spot");
        var failure = new InvalidOperationException("discard listener failed");
        var reported = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Locations.DiscardExecutionFailed = error => reported.TrySetResult(error);
        var first = 0;
        var second = 0;
        IDisposable? next = null;
        using var original = host.Locations.TryRegisterLeaseLoss(
            host.Locations.CaptureOwnerExecutionTerm(),
            key,
            slot =>
            {
                Interlocked.Increment(ref first);
                next = host.Locations.TryRegisterLeaseLoss(
                    host.Locations.CurrentTerm,
                    key,
                    secondSlot =>
                    {
                        Interlocked.Increment(ref second);
                        secondSlot.Dispose();
                    }
                );
                throw failure;
            }
        );
        try
        {
            await host.LoseLeaseAndReclaimAsync();
            Assert.Same(failure, await reported.Task.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(0, host.LocalDiscardSlotCount);
            Assert.Equal(0, Volatile.Read(ref second));
            await host.LoseLeaseAndReclaimAsync();
            Assert.Equal(1, Volatile.Read(ref first));
            Assert.Equal(1, Volatile.Read(ref second));
            Assert.Equal(0, host.LocalDiscardSlotCount);
        }
        finally
        {
            next?.Dispose();
        }
    }

    [Fact]
    public async Task Blocked_spot_creation_callback_does_not_prevent_recreation_after_lease_loss_and_late_completion_does_not_touch_new_generation()
    {
        await using var host = await RecreateHost.StartAsync(createActor: false);
        var firstEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseFirst = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var firstExited = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var calls = 0;
        host.Factory.OnSpotCreate = async () =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                firstEntered.TrySetResult();
                try
                {
                    await releaseFirst.Task;
                }
                finally
                {
                    firstExited.TrySetResult();
                }
            }
        };

        try
        {
            var firstCreate = host.GetOrCreateSpotAsync();
            await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            using var resume = new ManualResetEventSlim();
            var changed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            void PauseBeforeDiscard()
            {
                changed.TrySetResult();
                Assert.True(resume.Wait(TimeSpan.FromSeconds(15)));
            }
            host.Locations.OwnerTermChanged += PauseBeforeDiscard;
            var reclaim = Task.Run(() =>
                host.LoseLeaseAndReclaimAsync(drainLocalExecutions: false)
            );
            Task<ZLinkSpotCreateResult> recreation;
            try
            {
                await changed.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await host.WaitForReclaimedOwnerAsync().WaitAsync(TimeSpan.FromSeconds(10));
                host.Store.HoldAuthorityDelete = false;
                Assert.Equal(1, host.LocalDiscardSlotCount);
                recreation = host.GetOrCreateSpotAsync().AsTask();
            }
            finally
            {
                resume.Set();
                await reclaim;
                host.Locations.OwnerTermChanged -= PauseBeforeDiscard;
            }

            // While generation 1's OnCreateAsync is still blocked, generation 2 completes.
            var secondCreate = await recreation.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkSpotCreateState.Created, secondCreate.State);
            Assert.Equal(2UL, secondCreate.Spot.ObjectGeneration);
            Assert.Equal(0, host.LocalDiscardSlotCount);

            // Reverse-order completion: generation 1's late callback must finish and must not
            // remove generation 2. Do not swallow TimeoutException.
            releaseFirst.TrySetResult();
            await firstExited.Task.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                _ = await firstCreate.AsTask().WaitAsync(TimeSpan.FromSeconds(10));
            }
            catch (Exception ex) when (ex is ZLinkFrameworkException or OperationCanceledException)
            {
                // Expected: generation 1 was discarded/canceled on lease loss.
            }

            var existing = await host.GetOrCreateSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkSpotCreateState.Existing, existing.State);
            Assert.Equal(2UL, existing.Spot.ObjectGeneration);
            Assert.Equal(0, host.LocalDiscardSlotCount);
        }
        finally
        {
            releaseFirst.TrySetResult();
        }
    }

    [Fact]
    public async Task Actor_discard_detaches_and_allows_recreation_while_app_callback_blocks()
    {
        await using var host = await RecreateHost.StartAsync();
        var handlerEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseHandler = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var handlerExited = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Factory.OnHandle = async actor =>
        {
            if (actor.Instance == 1)
            {
                handlerEntered.TrySetResult();
                try
                {
                    await releaseHandler.Task;
                }
                finally
                {
                    handlerExited.TrySetResult();
                }
            }
        };

        try
        {
            var blockedRequest = host.RequestAsync().AsTask();
            await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await host.LoseLeaseAndReclaimAsync(drainLocalExecutions: false)
                .WaitAsync(TimeSpan.FromSeconds(10));
            await host.BeginReleaseWaitAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await host.PassReleaseWaitAsync(cleanupFirst: false)
                .WaitAsync(TimeSpan.FromSeconds(10));

            // While generation 1's real Actor handler callback is still blocked, generation 2 is
            // created because local and native registration detached without waiting for app
            // callbacks.
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(
                await host.GetOrCreateAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10))
            );
            Assert.Equal(2UL, created.Actor.ObjectGeneration);
            Assert.False(handlerExited.Task.IsCompleted);
            Assert.Equal(0, host.LocalDiscardSlotCount);

            // Releasing generation 1's blocked callback must not disturb generation 2.
            releaseHandler.TrySetResult();
            await handlerExited.Task.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                _ = await blockedRequest.WaitAsync(TimeSpan.FromSeconds(10));
            }
            catch (Exception ex) when (ex is ZLinkFrameworkException or OperationCanceledException)
            {
                // Expected if lease loss ended the in-flight request.
            }

            Assert.Equal(
                new RecreateReply(2, 1),
                await host.RequestAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10))
            );
            Assert.Equal(0, host.LocalDiscardSlotCount);
        }
        finally
        {
            releaseHandler.TrySetResult();
        }
    }

    [Fact]
    public async Task User_spot_recreates_while_member_actor_handler_blocks()
    {
        await using var host = await RecreateHost.StartAsync();
        var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.Factory.JoinedSpot = joined;
        var firstSpot = await host.GetOrCreateSpotAsync()
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(ZLinkSpotCreateState.Created, firstSpot.State);
        Assert.Equal(1UL, firstSpot.Spot.ObjectGeneration);

        await host.JoinSpotAsync(RecreateHost.SpotId).AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        await joined.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var handlerEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseHandler = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var handlerExited = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Factory.OnHandle = async actor =>
        {
            if (actor.Instance == 1)
            {
                handlerEntered.TrySetResult();
                try
                {
                    await releaseHandler.Task;
                }
                finally
                {
                    handlerExited.TrySetResult();
                }
            }
        };

        try
        {
            var blockedRequest = host.RequestAsync().AsTask();
            await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await host.LoseLeaseAndReclaimAsync(drainLocalExecutions: false)
                .WaitAsync(TimeSpan.FromSeconds(10));
            await host.BeginSpotReleaseWaitAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await host.PassReleaseWaitAsync(cleanupFirst: false)
                .WaitAsync(TimeSpan.FromSeconds(10));

            // While the discarded User Spot's member Actor handler is still blocked, recreating the
            // same-ID User Spot succeeds because local and native Spot registration detached
            // without waiting for app callbacks.
            var recreatedSpot = await host.GetOrCreateSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkSpotCreateState.Created, recreatedSpot.State);
            Assert.Equal(2UL, recreatedSpot.Spot.ObjectGeneration);
            Assert.False(handlerExited.Task.IsCompleted);
            Assert.Equal(0, host.LocalDiscardSlotCount);

            // Releasing the old member Actor's blocked callback must not disturb the new Spot.
            releaseHandler.TrySetResult();
            await handlerExited.Task.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                _ = await blockedRequest.WaitAsync(TimeSpan.FromSeconds(10));
            }
            catch (Exception ex) when (ex is ZLinkFrameworkException or OperationCanceledException)
            {
                // Expected if lease loss ended the in-flight request.
            }

            var existing = await host.GetOrCreateSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkSpotCreateState.Existing, existing.State);
            Assert.Equal(2UL, existing.Spot.ObjectGeneration);
            Assert.Equal(0, host.LocalDiscardSlotCount);
        }
        finally
        {
            releaseHandler.TrySetResult();
        }
    }

    [Fact]
    public async Task User_spot_recreates_while_spot_message_handler_blocks()
    {
        await using var host = await RecreateHost.StartAsync();
        var firstSpot = await host.GetOrCreateSpotAsync()
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(ZLinkSpotCreateState.Created, firstSpot.State);
        Assert.Equal(1UL, firstSpot.Spot.ObjectGeneration);

        var handlerEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseHandler = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var handlerExited = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Factory.OnSpotMessage = async spot =>
        {
            if (spot.Instance == 1)
            {
                handlerEntered.TrySetResult();
                try
                {
                    await releaseHandler.Task;
                }
                finally
                {
                    handlerExited.TrySetResult();
                }
            }
        };

        try
        {
            var blockedRequest = host.RequestSpotAsync().AsTask();
            await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await host.LoseLeaseAndReclaimAsync(drainLocalExecutions: false)
                .WaitAsync(TimeSpan.FromSeconds(10));
            await host.BeginSpotReleaseWaitAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await host.PassReleaseWaitAsync(cleanupFirst: false)
                .WaitAsync(TimeSpan.FromSeconds(10));

            var recreatedSpot = await host.GetOrCreateSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkSpotCreateState.Created, recreatedSpot.State);
            Assert.Equal(2UL, recreatedSpot.Spot.ObjectGeneration);
            Assert.False(handlerExited.Task.IsCompleted);
            await host.WaitForDiscardSlotsToClearAsync();
            Assert.False(handlerExited.Task.IsCompleted);

            var replyDuring = await host.RequestSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(2, replyDuring.Instance);

            releaseHandler.TrySetResult();
            await handlerExited.Task.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                _ = await blockedRequest.WaitAsync(TimeSpan.FromSeconds(10));
            }
            catch (Exception ex) when (ex is ZLinkFrameworkException or OperationCanceledException)
            {
                // Expected if lease loss ended the in-flight request.
            }

            var replyAfter = await host.RequestSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(2, replyAfter.Instance);
            Assert.Equal(0, host.LocalDiscardSlotCount);
        }
        finally
        {
            releaseHandler.TrySetResult();
        }
    }

    [Fact]
    public async Task User_spot_recreates_while_spot_timer_handler_blocks()
    {
        await using var host = await RecreateHost.StartAsync();
        var timerEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseTimer = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var timerExited = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        host.Factory.EnableSpotTimer = true;
        host.Factory.OnSpotTimer = async spot =>
        {
            if (spot.Instance == 1)
            {
                timerEntered.TrySetResult();
                try
                {
                    await releaseTimer.Task;
                }
                finally
                {
                    timerExited.TrySetResult();
                }
            }
        };

        try
        {
            var firstSpot = await host.GetOrCreateSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkSpotCreateState.Created, firstSpot.State);
            Assert.Equal(1UL, firstSpot.Spot.ObjectGeneration);

            host.AdvanceClock(TimeSpan.FromMilliseconds(20));
            await timerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await host.LoseLeaseAndReclaimAsync(drainLocalExecutions: false)
                .WaitAsync(TimeSpan.FromSeconds(10));
            await host.BeginSpotReleaseWaitAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await host.PassReleaseWaitAsync(cleanupFirst: false)
                .WaitAsync(TimeSpan.FromSeconds(10));

            var recreatedSpot = await host.GetOrCreateSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(ZLinkSpotCreateState.Created, recreatedSpot.State);
            Assert.Equal(2UL, recreatedSpot.Spot.ObjectGeneration);
            Assert.False(timerExited.Task.IsCompleted);
            await host.WaitForDiscardSlotsToClearAsync();
            Assert.False(timerExited.Task.IsCompleted);

            var replyDuring = await host.RequestSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(2, replyDuring.Instance);

            releaseTimer.TrySetResult();
            await timerExited.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var replyAfter = await host.RequestSpotAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(2, replyAfter.Instance);
            Assert.Equal(0, host.LocalDiscardSlotCount);
        }
        finally
        {
            releaseTimer.TrySetResult();
        }
    }

    [Fact]
    public async Task Actor_created_with_a_lost_store_response_serves_requests()
    {
        await using var host = await RecreateHost.StartAsync(createActor: false);
        host.Store.AfterCreationCommit = () =>
            Task.FromException(new TimeoutException("The Store response was lost."));

        Assert.IsType<ZLinkActorCreateResult.Created>(await host.GetOrCreateAsync());

        Assert.Equal(new RecreateReply(1, 1), await host.RequestAsync());
    }
}

internal sealed class RecreateHost : IAsyncDisposable
{
    internal const string ActorId = "recreated-actor";
    internal const string SpotId = "recreated-spot";
    private const string Mesh = "recreate";
    private readonly IHost _app;
    private readonly ControllableTimeProvider _time;
    private readonly ZLinkLocationRuntime _locations;
    private readonly ZLinkLocationOptions _options;

    private RecreateHost(
        IHost app,
        ControllableTimeProvider time,
        ZLinkLocationOptions options,
        CreationCommitStore store
    )
    {
        _app = app;
        Store = store;
        _time = time;
        _options = options;
        _locations = app.Services.GetRequiredService<ZLinkLocationRuntime>();
        Factory = app.Services.GetRequiredService<RecreateProbe>();
        Actors = app.Services.GetRequiredService<IZLinkActorManager>();
        Spots = app.Services.GetRequiredService<IZLinkSpotManager>();
    }

    internal ZLinkSpotNodeCatalog Catalog =>
        _app.Services.GetRequiredService<ZLinkFrameworkRuntime>().GetSpotNodeRuntime(Mesh).Catalog;

    internal RecreateProbe Factory { get; }

    internal IZLinkActorManager Actors { get; }

    internal IZLinkSpotManager Spots { get; }

    internal CreationCommitStore Store { get; }

    internal void AdvanceClock(TimeSpan delta) => _time.Advance(delta);

    internal ValueTask<RecreateSpotMessageReply> RequestSpotAsync() =>
        _app
            .Services.GetRequiredService<IZLinkSpotClient>()
            .RequestToSpot(SpotId, new RecreateSpotMessageRequest())
            .Async<RecreateSpotMessageReply>();

    internal bool HasLocalActor =>
        _app.Services.GetRequiredService<ZLinkFrameworkRuntime>()
            .TryGetActorState(ActorId, out var state) && state.Actor is not null;

    internal bool IsAdmissionOpen => _locations.IsOwnerAdmissionOpen;

    internal int LocalDiscardSlotCount => _locations.LocalDiscardSlotCount;

    internal async Task WaitForDiscardSlotsToClearAsync()
    {
        // The independent actor can finish detaching after the spot is recreated.
        var deadline = Task.Delay(TimeSpan.FromSeconds(5));
        while (LocalDiscardSlotCount != 0 && !deadline.IsCompleted)
            await Task.Delay(10);

        Assert.Equal(0, LocalDiscardSlotCount);
    }

    internal static async Task<RecreateHost> StartAsync(bool createActor = true)
    {
        // Creation deadlines read the system clock, so the controlled clock must stay behind it.
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        var store = new CreationCommitStore(
            ZLinkInMemoryLocationStore.CreateEmptyForTesting(new StoreWallClockTimeProvider(time))
        );
        ZLinkLocationOptions options = null!;
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<RecreateProbe>();
        builder.Services.AddZLinkFramework(o =>
        {
            o.DisableImplicitHandlerAutoRegistration();
            o.AddLocationStore(store);
            o.UseTestTimeProvider(time);
            options = o.ConfigureLocations();
            // The release wait is 23 seconds, so the host passes it and keeps its lease.
            options.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(1);
            options.OwnerIsolationTimeout = TimeSpan.FromSeconds(48);
            var objects = o.AddRouteMesh(Mesh).Listen("tcp://127.0.0.1:0").Objects().Server();
            objects.AddEntrySpot<RecreateEntry>();
            objects.AddInstanceSpotFactory<RecreateInstance>(
                "lease-instance",
                f => f.DisableRelocation()
            );
            objects.AddActorFactory<RecreateActor, RecreateActorFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
            objects.AddSpotFactory<RecreateSpot>(
                "room",
                factory =>
                    factory.ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide).DisableRelocation()
            );
        });
        var app = builder.Build();
        await app.StartAsync();
        var host = new RecreateHost(app, time, options, store);
        if (!createActor)
            return host;
        Assert.IsType<ZLinkActorCreateResult.Created>(await host.GetOrCreateAsync());
        Assert.Equal(new RecreateReply(1, 1), await host.RequestAsync());
        return host;
    }

    /// <summary>
    /// The lease expires, the renewal that finds out discards the Actor, and the same process
    /// claims again.
    /// </summary>
    internal ZLinkLocationRuntime Locations => _locations;

    internal async Task WaitForReclaimedOwnerAsync()
    {
        if (!_locations.IsOwnerAdmissionOpen)
            await _locations.RenewOwnerLeaseOnceAsync(CancellationToken.None);
    }

    internal Task LoseLeaseAndReclaimAsync() =>
        LoseLeaseAndReclaimAsync(drainLocalExecutions: true);

    internal async Task LoseLeaseAndReclaimAsync(bool drainLocalExecutions)
    {
        var lost = _locations.OwnerToken;
        var renewed = NextRenewalAsync();
        Store.HoldAuthorityDelete = true;
        try
        {
            _time.Advance(
                _options.OwnerLeaseTtl
                    + _options.OwnerLeaseFencingMargin
                    + _options.OwnerLeaseRenewInterval
            );
            await renewed;
            Assert.NotEqual(lost, _locations.OwnerToken);
            if (drainLocalExecutions)
                await _locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        }
        finally
        {
            Store.HoldAuthorityDelete = false;
        }
    }

    /// <summary>Starts the release wait of the lost token (§6.1, t0).</summary>
    internal async Task BeginReleaseWaitAsync()
    {
        var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await GetOrCreateAsync()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
    }

    internal async Task BeginSpotReleaseWaitAsync()
    {
        var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await GetOrCreateSpotAsync()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
    }

    /// <summary>
    /// Advances past the release wait. With <paramref name="cleanupFirst"/>, the discarded
    /// authority is cleaned up before returning; otherwise authority deletion is deferred for
    /// this renewal so the caller can recreate first.
    /// </summary>
    internal async Task PassReleaseWaitAsync(bool cleanupFirst)
    {
        var releaseWait = ZLinkLocationTimeRules.ReleaseWait(_options);
        _time.AdjustUtc(releaseWait);
        _time.AdvanceMonotonicWithoutTimers(releaseWait);
        if (cleanupFirst)
        {
            await RenewAsync();
            return;
        }
        Store.HoldAuthorityDelete = true;
        try
        {
            await RenewAsync();
        }
        finally
        {
            Store.HoldAuthorityDelete = false;
        }
    }

    /// <summary>
    /// The admission deadline passes while the lease is still valid in the Store.
    /// </summary>
    internal void CloseAdmission()
    {
        Store.HoldLeaseWrites();
        _time.AdvanceMonotonicWithoutTimers(_options.OwnerLeaseTtl);
        Assert.False(IsAdmissionOpen);
    }

    /// <summary>Runs one heartbeat, including its cleanup of discarded Actors.</summary>
    internal async Task RenewAsync()
    {
        var renewed = NextRenewalAsync();
        // CloseAdmission already made the next heartbeat due and held its write; advancing the
        // clock here would expire that in-flight attempt and trigger a conflicting second renewal.
        if (!Store.ReleaseLeaseWrites())
            _time.Advance(_options.OwnerLeaseRenewInterval);
        await renewed;
    }

    internal ValueTask<ZLinkActorCreateResult> GetOrCreateAsync() =>
        Actors.GetOrCreate(ActorId, "actor").InMesh(Mesh).Async();

    internal ValueTask<ZLinkSpotCreateResult> GetOrCreateSpotAsync() =>
        Spots.GetOrCreate(SpotId, "room").InMesh(Mesh).Async();

    internal ValueTask<RecreateReply> RequestAsync() =>
        _app
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(ActorId, new RecreateRequest())
            .Async<RecreateReply>();

    internal ValueTask<RecreateJoinReply> JoinSpotAsync(string spotId) =>
        _app
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(ActorId, new RecreateJoinRequest(spotId))
            .Async<RecreateJoinReply>();

    // The runtime raises this after the cleanup of that renewal has completed.
    private Task NextRenewalAsync()
    {
        var renewed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnRenewed(ZLinkOwnerLeaseRenewal _)
        {
            _locations.OwnerLeaseRenewed -= OnRenewed;
            renewed.TrySetResult();
        }
        _locations.OwnerLeaseRenewed += OnRenewed;
        return renewed.Task.WaitAsync(TimeSpan.FromSeconds(30));
    }

    public async ValueTask DisposeAsync()
    {
        Store.ReleaseLeaseWrites();
        try
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await _time
                .RunWithRealTimeAdvanceAsync(() => _app.StopAsync(deadline.Token))
                .ConfigureAwait(false);
        }
        finally
        {
            _app.Dispose();
        }
    }
}

/// <summary>Runs a step after the Store applied a creation and before the runtime learns it.</summary>
internal sealed class CreationCommitStore(IZLinkLocationStore inner) : IZLinkLocationStore
{
    private Func<Task>? _afterCreationCommit;
    private int _holdAuthorityDelete;
    private TaskCompletionSource? _leaseWriteGate;

    internal Func<Task>? AfterCreationCommit
    {
        set => Volatile.Write(ref _afterCreationCommit, value);
    }

    internal bool HoldAuthorityDelete
    {
        get => Volatile.Read(ref _holdAuthorityDelete) != 0;
        set => Volatile.Write(ref _holdAuthorityDelete, value ? 1 : 0);
    }

    internal void HoldLeaseWrites()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Interlocked.CompareExchange(ref _leaseWriteGate, gate, null);
    }

    internal bool ReleaseLeaseWrites() =>
        Interlocked.Exchange(ref _leaseWriteGate, null)?.TrySetResult() == true;

    public ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    ) => inner.ReadAsync(key, cancellationToken);

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        if (
            Volatile.Read(ref _leaseWriteGate) is { } gate
            && request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(put => put.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal))
        )
            await gate.Task.WaitAsync(cancellationToken);
        if (
            HoldAuthorityDelete
            && request
                .Mutations.OfType<ZLinkStoreMutation.Delete>()
                .Any(del => del.Key.Value.StartsWith("authority\0", StringComparison.Ordinal))
        )
            throw new TimeoutException("Deferred authority cleanup.");
        var result = await inner.WriteAsync(request, cancellationToken);
        if (
            result is ZLinkStoreWriteResult.Applied
            && request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(put => put.Key.Value.Contains("creation-terminal\0", StringComparison.Ordinal))
            && Interlocked.Exchange(ref _afterCreationCommit, null) is { } step
        )
            await step();
        return result;
    }

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    ) => inner.ScanAsync(request, cancellationToken);
}

public sealed record RecreateRequest;

public sealed record RecreateReply(int Instance, int Count);

public sealed record RecreateJoinRequest(string SpotId);

public sealed record RecreateJoinReply;

public sealed record RecreateSpotMessageRequest;

public sealed record RecreateSpotMessageReply(int Instance);

public sealed class RecreateProbe
{
    public int Created;
    public int SpotCreated;

    /// <summary>Decides the next creation only.</summary>
    internal Func<Task<bool>>? OnCreate;

    /// <summary>Optional hook run inside the Actor factory before returning the Actor.</summary>
    internal Func<Task>? OnFactoryCreate;

    /// <summary>Optional hook run inside the Spot OnCreateAsync before returning.</summary>
    internal Func<Task>? OnSpotCreate;

    /// <summary>Optional hook run inside the Actor request handler.</summary>
    internal Func<RecreateActor, Task>? OnHandle;

    /// <summary>Optional hook run inside the Spot message handler.</summary>
    internal Func<RecreateSpot, Task>? OnSpotMessage;

    /// <summary>Optional hook run inside the Spot timer handler.</summary>
    internal Func<RecreateSpot, Task>? OnSpotTimer;

    /// <summary>Registers a periodic timer on RecreateSpot when true.</summary>
    internal bool EnableSpotTimer;

    /// <summary>Optional signal completed when an Actor joins RecreateSpot.</summary>
    internal TaskCompletionSource? JoinedSpot;
}

public sealed class RecreateInstance(IZLinkInstanceSpotContext context) : IZLinkInstanceSpot
{
    public IZLinkInstanceSpotContext Context { get; } = context;

    public ValueTask OnInitializeAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class RecreateSpot(IZLinkSpotContext context, RecreateProbe probe)
    : IZLinkSpot<RecreateActor>
{
    public IZLinkSpotContext Context { get; } = context;

    public int Instance { get; } = Interlocked.Increment(ref probe.SpotCreated);

    public void Configure()
    {
        Context.Handlers.AddActorPacket<RecreateSpotRequestHandler, RecreateActor>();
        Context.Handlers.AddPacket<RecreateSpotMessageHandler>();
    }

    public async ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
        ZLinkMessage createRequest,
        CancellationToken ct
    )
    {
        if (probe.EnableSpotTimer)
            await Context
                .AddTimer<RecreateSpotTimerHandler>(
                    "spot-tick",
                    TimeSpan.FromMilliseconds(10),
                    cancellationToken: ct
                )
                .ConfigureAwait(false);
        if (probe.OnSpotCreate is { } hook)
            await hook();
        return ZLinkSpotCreateResponse.Accept();
    }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actor,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(RecreateActor actor, CancellationToken ct)
    {
        probe.JoinedSpot?.TrySetResult();
        return ValueTask.CompletedTask;
    }

    public ValueTask OnLeaveActorAsync(RecreateActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class RecreateActor(IZLinkActorContext context, int instance) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;
    public int Instance { get; } = instance;
    public int Count;
}

public sealed class RecreateActorFactory(RecreateProbe probe) : IZLinkActorFactory<RecreateActor>
{
    public async ValueTask<RecreateActor> CreateAsync(
        IZLinkActorContext context,
        CancellationToken ct = default
    )
    {
        if (probe.OnFactoryCreate is { } hook)
            await hook();
        return new RecreateActor(context, Interlocked.Increment(ref probe.Created));
    }
}

public sealed class RecreateEntry(IZLinkEntrySpotContext context, RecreateProbe probe)
    : IZLinkEntrySpot<RecreateActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public async ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
        RecreateActor actor,
        ZLinkMessage createRequest,
        CancellationToken ct
    ) =>
        Interlocked.Exchange(ref probe.OnCreate, null) is not { } decide || await decide()
            ? ZLinkActorCreateResponse.Accept()
            : ZLinkActorCreateResponse.Reject();

    public void Configure()
    {
        Context.Handlers.AddActorPacket<RecreateRequestHandler, RecreateActor>();
        Context.Handlers.AddActorPacket<RecreateJoinHandler, RecreateActor>();
    }

    public ValueTask OnJoinedActorAsync(RecreateActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(RecreateActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class RecreateRequestHandler(RecreateProbe probe)
    : IZLinkEntrySpotActorRequestHandler<
        RecreateEntry,
        RecreateActor,
        RecreateRequest,
        RecreateReply
    >
{
    public async ValueTask<RecreateReply> HandleAsync(
        RecreateEntry spot,
        RecreateActor actor,
        IZLinkMessageContext context,
        RecreateRequest request,
        CancellationToken ct
    )
    {
        if (probe.OnHandle is { } hook)
            await hook(actor);
        return new RecreateReply(actor.Instance, ++actor.Count);
    }
}

public sealed class RecreateJoinHandler
    : IZLinkEntrySpotActorRequestHandler<
        RecreateEntry,
        RecreateActor,
        RecreateJoinRequest,
        RecreateJoinReply
    >
{
    public ValueTask<RecreateJoinReply> HandleAsync(
        RecreateEntry spot,
        RecreateActor actor,
        IZLinkMessageContext context,
        RecreateJoinRequest request,
        CancellationToken ct
    )
    {
        actor.Context.JoinSpot(request.SpotId).Defer();
        return ValueTask.FromResult(new RecreateJoinReply());
    }
}

public sealed class RecreateSpotRequestHandler(RecreateProbe probe)
    : IZLinkSpotActorRequestHandler<RecreateSpot, RecreateActor, RecreateRequest, RecreateReply>
{
    public async ValueTask<RecreateReply> HandleAsync(
        RecreateSpot spot,
        RecreateActor actor,
        IZLinkMessageContext context,
        RecreateRequest request,
        CancellationToken ct
    )
    {
        if (probe.OnHandle is { } hook)
            await hook(actor);
        return new RecreateReply(actor.Instance, ++actor.Count);
    }
}

public sealed class RecreateSpotMessageHandler(RecreateProbe probe)
    : IZLinkSpotRequestHandler<RecreateSpot, RecreateSpotMessageRequest, RecreateSpotMessageReply>
{
    public async ValueTask<RecreateSpotMessageReply> HandleAsync(
        RecreateSpot spot,
        IZLinkMessageContext context,
        RecreateSpotMessageRequest request,
        CancellationToken ct
    )
    {
        if (probe.OnSpotMessage is { } hook)
            await hook(spot);
        return new RecreateSpotMessageReply(spot.Instance);
    }
}

public sealed class RecreateSpotTimerHandler(RecreateProbe probe)
    : IZLinkSpotTimerHandler<RecreateSpot>
{
    public async ValueTask HandleAsync(
        RecreateSpot spot,
        ZLinkTimerTick tick,
        CancellationToken cancellationToken
    )
    {
        if (probe.OnSpotTimer is { } hook)
            await hook(spot);
    }
}
