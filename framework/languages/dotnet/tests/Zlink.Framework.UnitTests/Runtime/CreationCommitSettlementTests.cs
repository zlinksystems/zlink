using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §7: a cancelled, timed out or lost response does not tell whether Ready was
/// committed. Whichever way the Store settled it, the host that prepared the object follows.
/// </summary>
public sealed class CreationCommitSettlementTests
{
    private const string Actor = "actor";
    private const string Spot = "spot";
    private const string Instance = "instance";

    [Theory]
    [InlineData(Actor, false)]
    [InlineData(Spot, false)]
    [InlineData(Actor, true)]
    [InlineData(Spot, true)]
    public async Task Cancellation_before_the_first_submission_returns_the_reservation(
        string kind,
        bool drain
    )
    {
        await using var host = await SettlementHost.StartAsync(kind);
        using var request = new CancellationTokenSource();
        var writes = 0;
        var aborting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.Store.OnReadyCommit = (apply, _) =>
        {
            Interlocked.Increment(ref writes);
            return apply();
        };
        host.Store.BeforeAbort = async token =>
        {
            aborting.TrySetResult();
            await release.Task.WaitAsync(token);
        };
        host.CancelAtCommitBoundary(request);

        Task<ZLinkFrameworkTerminationResult>? stopping = null;
        try
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                host.CreateAtTargetAsync(host.NewCreationOperation(), request.Token)
                    .WaitAsync(TestTimeouts.Hang)
            );
            await aborting.Task.WaitAsync(TestTimeouts.Hang);
            Assert.Equal(1, host.ActiveAdmissions);
            if (drain)
            {
                var started = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                using var registration = host.ShutdownStarted.Register(() =>
                    started.TrySetResult()
                );
                stopping = host.ShutdownAsync(TimeSpan.FromSeconds(10));
                await started.Task.WaitAsync(TestTimeouts.Hang);
                Assert.False(stopping.IsCompleted);
            }
        }
        finally
        {
            release.TrySetResult();
        }

        await host.WaitForReleasedAdmissionAsync();
        Assert.Equal(0, Volatile.Read(ref writes));
        if (stopping is null)
        {
            Assert.False(host.HasLocalObject);
            Assert.False(await host.HasAuthorityAsync());
            Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
        }
        else
        {
            Assert.Equal(
                ZLinkFrameworkTerminationOutcome.Stopped,
                (await stopping.WaitAsync(TestTimeouts.Hang)).Outcome
            );
            Assert.IsNotType<ZLinkStoreReadResult.Found>(
                await host.Store.ReadAsync(host.AuthorityKey)
            );
        }
    }

    [Theory]
    [InlineData(Actor, true, true)]
    [InlineData(Actor, true, false)]
    [InlineData(Actor, false, true)]
    [InlineData(Actor, false, false)]
    [InlineData(Spot, true, true)]
    [InlineData(Spot, true, false)]
    [InlineData(Spot, false, true)]
    [InlineData(Spot, false, false)]
    public async Task Pending_ready_write_has_no_failure_reply(
        string kind,
        bool applied,
        bool shutdown
    )
    {
        await using var host = await SettlementHost.StartAsync(kind);
        using var deadline = new CancellationTokenSource();
        using var call = CancellationTokenSource.CreateLinkedTokenSource(
            deadline.Token,
            host.ShutdownStarted
        );
        var operation = host.NewCreationOperation();
        Task<ZLinkFrameworkTerminationResult>? stopping = null;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.Store.OnReadyCommit = async (apply, token) =>
        {
            var result = applied ? await apply() : null;
            entered.TrySetResult();
            await release.Task.WaitAsync(token);
            return result ?? await apply();
        };

        var creation = host.CreateAtTargetAsync(operation, call.Token);
        try
        {
            await entered.Task.WaitAsync(TestTimeouts.Hang);
            if (shutdown)
                stopping = host.ShutdownAsync(TimeSpan.FromSeconds(10));
            else
                deadline.CancelAfter(TimeSpan.Zero);
            await Assert.ThrowsAsync<ZLinkTargetReservation.OutcomeUnconfirmedException>(() =>
                creation.WaitAsync(TestTimeouts.Hang)
            );
        }
        finally
        {
            release.TrySetResult();
        }

        if (stopping is not null)
        {
            Assert.Equal(
                ZLinkFrameworkTerminationOutcome.Stopped,
                (await stopping.WaitAsync(TestTimeouts.Hang)).Outcome
            );
        }
        else
        {
            await host.WaitUntilServesAsync();
            Assert.Equal(CreatedAs.Existing, await host.GetOrCreateAsync());
            host.AssertFirstMessageHandledOnce();
        }
        Assert.IsType<ZLinkStoreReadResult.Found>(
            await host.Store.ReadAsync(ZLinkProviderLocationRepository.TerminalKey(operation))
        );
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task A_lost_ready_response_still_opens_the_object(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            await apply();
            throw new TimeoutException("The Store response was lost.");
        };

        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());

        await host.AssertServesAsync();
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageHandledOnce();
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task A_lost_ready_response_and_a_failed_read_still_open_the_object(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            await apply();
            host.Store.FailTerminalReads(1);
            throw new TimeoutException("The Store response was lost.");
        };

        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());

        await host.AssertServesAsync();
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageHandledOnce();
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task A_ready_commit_that_was_not_applied_leaves_the_id_free(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        host.Store.OnReadyCommit = (_, _) =>
            throw new TimeoutException("The Store did not apply the commit.");

        if (kind == Instance)
        {
            await Assert.ThrowsAnyAsync<Exception>(() => host.GetOrCreateAsync());
            await host.WaitForReleasedAdmissionAsync();
            host.AssertFirstMessageNotHandled();

            Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
            await host.AssertServesAsync();
            host.AssertFirstMessageNotHandled();
            return;
        }

        // Location runtime §7: while the reservation still stands, Actor and User Spot resubmit
        // the decided Ready write without re-running the factory callback.
        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
        await host.AssertServesAsync();
        await host.WaitForReleasedAdmissionAsync();
        Assert.Equal(CreatedAs.Existing, await host.GetOrCreateAsync());
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task A_commit_found_after_the_request_was_cancelled_opens_the_object(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        using var request = new CancellationTokenSource();
        host.Store.OnReadyCommit = async (apply, cancellation) =>
        {
            await apply();
            host.Store.FailTerminalReads(int.MaxValue);
            request.Cancel();
            cancellation.ThrowIfCancellationRequested();
            throw new TimeoutException("The Store response was lost.");
        };

        // The caller leaves while the Store still cannot say what happened.
        await Assert.ThrowsAnyAsync<Exception>(() => host.GetOrCreateAsync(request.Token));
        // The request read the result at most twice, so later reads are the host's own.
        await host.Store.WaitForFailedTerminalReadsAsync(4);
        var heldWhileUnknown = host.ActiveAdmissions;
        host.Store.FailTerminalReads(0);

        await host.WaitUntilServesAsync();
        Assert.Equal(CreatedAs.Existing, await host.GetOrCreateAsync());
        // MeshNode §5.1: the activation is over only when its outcome is known.
        Assert.Equal(1, heldWhileUnknown);
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageHandledOnce();
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task A_request_cancelled_after_the_commit_does_not_cancel_the_publication(
        string kind
    )
    {
        await using var host = await SettlementHost.StartAsync(kind);
        using var request = new CancellationTokenSource();
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var applied = await apply();
            request.Cancel();
            return applied;
        };

        _ = await Record.ExceptionAsync(() => host.GetOrCreateAsync(request.Token));

        await host.WaitUntilServesAsync();
        Assert.Equal(CreatedAs.Existing, await host.GetOrCreateAsync());
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageHandledOnce();
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    public async Task An_accepted_creation_keeps_its_ready_authority(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var committed = await apply();
            entered.TrySetResult();
            await release.Task;
            return committed;
        };

        try
        {
            var caller = host.GetOrCreateAsync();
            await entered.Task.WaitAsync(TestTimeouts.Hang);
            var failure = await Record.ExceptionAsync(() =>
                caller.WaitAsync(TimeSpan.FromSeconds(15))
            );
            Assert.Equal(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                Assert.IsType<ZLinkFrameworkException>(failure).Kind
            );
        }
        finally
        {
            release.TrySetResult();
        }

        await host.WaitUntilServesAsync();
        Assert.Equal(CreatedAs.Existing, await host.GetOrCreateAsync());
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageHandledOnce();
    }

    [Fact]
    public async Task A_cancelled_actor_request_does_not_replay_a_committed_creation()
    {
        await using var host = await SettlementHost.StartAsync(Actor);
        using var request = new CancellationTokenSource();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var committed = await apply();
            entered.TrySetResult();
            await release.Task;
            return committed;
        };

        try
        {
            var caller = host.GetOrCreateAsync(request.Token);
            await entered.Task.WaitAsync(TestTimeouts.Hang);
            request.Cancel();
            var failure = await Record.ExceptionAsync(() => caller);
            Assert.IsAssignableFrom<OperationCanceledException>(failure);
        }
        finally
        {
            release.TrySetResult();
        }

        await host.WaitUntilServesAsync();
        Assert.Equal(CreatedAs.Existing, await host.GetOrCreateAsync());
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageHandledOnce();
    }

    [Fact]
    public async Task Graceful_shutdown_waits_for_an_accepted_instance_commit()
    {
        await using var host = await SettlementHost.StartAsync(Instance);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = host.ShutdownStarted.Register(() => started.TrySetResult());
        host.Store.OnReadyCommit = async (apply, token) =>
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(token);
            return await apply();
        };
        var caller = host.GetOrCreateAsync();
        try
        {
            await entered.Task.WaitAsync(TestTimeouts.Hang);
            var shutdown = host.ShutdownAsync(TimeSpan.FromSeconds(10));
            await started.Task.WaitAsync(TestTimeouts.Hang);
            Assert.False(shutdown.IsCompleted);
            Assert.Equal(1, host.ActiveAdmissions);
            release.TrySetResult();
            Assert.Equal(CreatedAs.Created, await caller.WaitAsync(TestTimeouts.Hang));
            Assert.Equal(
                ZLinkFrameworkTerminationOutcome.Stopped,
                (await shutdown.WaitAsync(TestTimeouts.Hang)).Outcome
            );
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task Stopping_the_host_ends_the_search_for_an_unknown_outcome(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        using var request = new CancellationTokenSource();
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            await apply();
            host.Store.FailTerminalReads(int.MaxValue);
            request.Cancel();
            throw new TimeoutException("The Store response was lost.");
        };
        await Assert.ThrowsAnyAsync<Exception>(() => host.GetOrCreateAsync(request.Token));
        await host.Store.WaitForFailedTerminalReadsAsync(4);

        var stopped = await host.ShutdownAsync(TimeSpan.FromSeconds(1))
            .WaitAsync(TestTimeouts.Hang);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, stopped.Outcome);

        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageNotHandled();
    }

    /// <summary>
    /// Location runtime §2: the first message exists only in the run that received it, so a later
    /// run cannot handle it.
    /// </summary>
    [Fact]
    public async Task A_new_host_does_not_handle_a_first_message_whose_commit_stayed_unknown()
    {
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        await using var host = await SettlementHost.StartAsync(Instance, storeTime: time);
        using var request = new CancellationTokenSource();
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            await apply();
            host.Store.FailTerminalReads(int.MaxValue);
            request.Cancel();
            throw new TimeoutException("The Store response was lost.");
        };
        await Assert.ThrowsAnyAsync<Exception>(() => host.GetOrCreateAsync(request.Token));
        await host.Store.WaitForFailedTerminalReadsAsync(4);

        var stopped = await host.ShutdownAsync(TimeSpan.FromSeconds(1))
            .WaitAsync(TestTimeouts.Hang);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, stopped.Outcome);
        host.Store.FailTerminalReads(0);
        time.AdjustUtc(host.OwnerLeaseTtl);
        time.AdvanceMonotonicWithoutTimers(host.OwnerLeaseTtl);
        await using var next = await host.StartNextAsync(time);
        await next.BeginReleaseWaitAsync();
        next.PassReleaseWait();
        await next.RenewAsync(next.RenewInterval);

        Assert.Equal(CreatedAs.Created, await next.GetOrCreateAsync());
        await next.AssertServesAsync();
        host.AssertFirstMessageNotHandled();
        next.AssertFirstMessageNotHandled();
    }

    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task An_object_created_while_admission_closes_serves_after_the_renewal(string kind)
    {
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        await using var host = await SettlementHost.StartAsync(
            kind,
            time,
            storeTime: new ControllableTimeProvider(time.GetUtcNow())
        );
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var applied = await apply();
            host.CloseAdmission();
            return applied;
        };

        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
        await host.RenewAsync(host.RenewInterval);

        await host.AssertServesAsync();
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageHandledOnce();
    }

    /// <summary>
    /// Location runtime §5.1: an object of an ended lease is discarded, also when the lease ends
    /// between its Ready commit and its publication.
    /// </summary>
    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task An_object_whose_lease_ends_after_the_commit_is_discarded(string kind)
    {
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        await using var host = await SettlementHost.StartAsync(kind, time);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var applied = await apply();
            await host.LoseLeaseAndReclaimAsync();
            return applied;
        };

        if (kind == Instance)
        {
            // Nobody handles the first message any more, so its sender has to hear about it.
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                host.GetOrCreateAsync()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        }
        else
            // §7: the Store recorded Created together with Ready.
            Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());

        await host.DrainDiscardedAsync();
        Assert.False(host.HasLocalObject);
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageNotHandled();
        // Location runtime §5.1: the host that discarded its own object cleans it up without
        // waiting for the release wait.
        await host.RenewAsync(host.RenewInterval);
        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
        await host.AssertServesAsync();
    }

    /// <summary>
    /// Location runtime §5.1: the host that discards an object also ends its authority, without a
    /// new creation call.
    /// </summary>
    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task The_authority_of_an_object_whose_lease_ended_before_it_opened_is_cleaned_up(
        string kind
    )
    {
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        await using var host = await SettlementHost.StartAsync(kind, time);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var applied = await apply();
            await host.LoseLeaseAndReclaimAsync();
            return applied;
        };
        if (kind == Instance)
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() => host.GetOrCreateAsync());
        else
            Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
        await host.DrainDiscardedAsync();
        // Location runtime §5.1: the host that discarded its own object cleans it up without
        // waiting for the release wait.
        await host.RenewAsync(host.RenewInterval);

        Assert.False(await host.HasAuthorityAsync());
        Assert.False(await host.IsTrackedAsync());
    }

    /// <summary>
    /// Location runtime §5.1: during a Store outage the host keeps only the objects that were
    /// Ready before it. An object that was still being created belongs to the ended lease.
    /// </summary>
    [Theory]
    [InlineData(Actor)]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task An_object_whose_lease_ends_in_a_store_outage_after_the_commit_is_discarded(
        string kind
    )
    {
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        await using var host = await SettlementHost.StartAsync(kind, time);
        var committed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var applied = await apply();
            committed.SetResult();
            await release.Task;
            return applied;
        };

        var first = host.GetOrCreateAsync();
        try
        {
            await committed.Task.WaitAsync(TestTimeouts.Hang);
            await host.StartStoreOutageAsync();
            await host.LoseLeaseAndReclaimAsync();
        }
        finally
        {
            release.TrySetResult();
        }

        if (kind == Instance)
            Assert.Equal(
                ZLinkFrameworkErrorKind.ShuttingDown,
                (await Assert.ThrowsAsync<ZLinkFrameworkException>(() => first)).Kind
            );
        else
            Assert.Equal(CreatedAs.Created, await first);

        await host.DrainDiscardedAsync();
        Assert.False(host.HasLocalObject);
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageNotHandled();
        await host.RenewAsync(host.RenewInterval);
        host.PassReleaseWait();
        await host.RenewAsync(host.RenewInterval);
        Assert.False(await host.HasAuthorityAsync());
        Assert.False(await host.IsTrackedAsync());

        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
        await host.AssertServesAsync();
    }

    /// <summary>
    /// Location runtime §7.1: the reservation ID, made before the request, tells its own
    /// reservation after a lost answer.
    /// </summary>
    [Fact]
    public async Task A_lost_reservation_response_still_opens_the_instance()
    {
        await using var host = await SettlementHost.StartAsync(Instance);
        host.Store.OnReserve = async (apply, _) =>
        {
            await apply();
            throw new TimeoutException("The Store response was lost.");
        };

        await host.GetOrCreateAsync();

        await host.AssertServesAsync();
        host.AssertFirstMessageHandledOnce();
        await host.WaitForReleasedAdmissionAsync();
    }

    [Fact]
    public async Task A_request_cancelled_during_its_reservation_leaves_the_id_free()
    {
        await using var host = await SettlementHost.StartAsync(Instance);
        using var request = new CancellationTokenSource();
        host.Store.OnReserve = async (apply, cancellation) =>
        {
            await apply();
            request.Cancel();
            cancellation.ThrowIfCancellationRequested();
            throw new TimeoutException("The Store response was lost.");
        };
        await Assert.ThrowsAnyAsync<Exception>(() => host.GetOrCreateAsync(request.Token));

        await host.WaitUntilCreatedAsync();

        await host.AssertServesAsync();
        host.AssertFirstMessageNotHandled();
    }

    /// <summary>
    /// Location runtime §7.1: a reservation can take effect after the operation that submitted it
    /// has ended. The owner lease renewal finds and removes it.
    /// </summary>
    [Fact]
    public async Task A_reservation_that_takes_effect_after_its_request_ended_is_removed()
    {
        var time = new ControllableTimeProvider(DateTimeOffset.UtcNow - TimeSpan.FromHours(1));
        await using var host = await SettlementHost.StartAsync(Instance, time);
        using var request = new CancellationTokenSource();
        var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Func<Task<ZLinkStoreWriteResult>>? reserve = null;
        host.Store.OnReserve = (apply, _) =>
        {
            reserve = apply;
            host.Store.NextAuthorityRead = released;
            request.Cancel();
            throw new TimeoutException("The Store response was lost.");
        };
        await Assert.ThrowsAnyAsync<Exception>(() => host.GetOrCreateAsync(request.Token));
        // The ended operation found nothing to remove.
        await released.Task.WaitAsync(TestTimeouts.Hang);
        Assert.False(await host.HasAuthorityAsync());

        Assert.IsType<ZLinkStoreWriteResult.Applied>(await reserve!());
        Assert.True(await host.HasAuthorityAsync());
        await host.RenewAsync(host.RenewInterval);

        await host.WaitUntilReleasedAsync();
        host.AssertFirstMessageNotHandled();
        Assert.Equal(CreatedAs.Created, await host.GetOrCreateAsync());
    }

    [Theory]
    [InlineData(Spot)]
    [InlineData(Instance)]
    public async Task A_commit_that_arrives_after_the_node_closed_leaves_no_spot_behind(string kind)
    {
        await using var host = await SettlementHost.StartAsync(kind);
        host.Store.OnReadyCommit = async (apply, _) =>
        {
            var applied = await apply();
            // The host stop has already taken its list of Spots.
            await host.CloseSpotsAsync();
            return applied;
        };

        _ = await Record.ExceptionAsync(() => host.GetOrCreateAsync());

        Assert.False(host.HasLocalObject);
        await host.WaitForReleasedAdmissionAsync();
        host.AssertFirstMessageNotHandled();
    }

    /// <summary>
    /// Ready can be committed and its object can end again while the Store is asked. Only a result
    /// that is still missing after the authority is gone says that nothing was committed.
    /// </summary>
    [Fact]
    public async Task An_object_that_ended_between_the_two_reads_was_created()
    {
        var operation = new ZLinkCreationOperationId(RoutingId.From("source"), 1, 1, 2);
        var store = new EndedCreationStore(operation);

        var settled = await new ZLinkObjectReservation(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey("ended"),
            "1",
            1,
            1,
            "reservation",
            new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.From("node")),
            1,
            new ZLinkLocationOwnerToken("owner", 1)
        ).SettleCommitAsync(store, operation, CancellationToken.None);

        Assert.NotNull(settled.Terminal);
        Assert.Null(settled.Committed);
    }

    [Fact]
    public async Task A_failure_after_the_request_left_a_stopped_host_is_observed()
    {
        await using var host = await SettlementHost.StartAsync(Actor);
        await host.StopAsync();
        var unobserved = 0;
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            if (args.Exception.ToString().Contains("late discard failed", StringComparison.Ordinal))
                Interlocked.Increment(ref unobserved);
        }
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await host.AbandonSettlementAsync(new InvalidOperationException("late discard failed"));
            for (var pass = 0; pass < 3; pass++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        Assert.Equal(0, Volatile.Read(ref unobserved));
    }

    /// <summary>Its Ready is committed and released again right after the first read.</summary>
    private sealed class EndedCreationStore(ZLinkCreationOperationId created)
        : ZLinkLocationStoreTestDouble
    {
        private int _terminalReads;

        public override ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        ) =>
            ValueTask.FromResult<ZLinkCreationTerminalReadResult>(
                Interlocked.Increment(ref _terminalReads) == 1
                    ? new ZLinkCreationTerminalReadResult.Missing(DateTimeOffset.UnixEpoch)
                    : new ZLinkCreationTerminalReadResult.Found(
                        new ZLinkCreationTerminalRecord(
                            created,
                            new byte[] { 1 },
                            DateTimeOffset.UnixEpoch.AddMinutes(5),
                            DateTimeOffset.UnixEpoch
                        )
                    )
            );

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        ) =>
            ValueTask.FromResult<ZLinkAuthorityReadResult>(
                new ZLinkAuthorityReadResult.Missing(DateTimeOffset.UnixEpoch)
            );
    }
}

internal enum CreatedAs
{
    Created,
    Existing,
}

/// <summary>
/// One host with an Actor type, a User Spot type and an Instance Spot type on a scripted Store. An
/// Instance Spot has no creation call, so here its creation is the message that activates it.
/// </summary>
internal sealed class SettlementHost : IAsyncDisposable
{
    private const string Id = "settled-object";
    private readonly SpotCloseHost _host;
    private readonly string _kind;
    private int _messages;
    private readonly ControllableTimeProvider? _time;
    private readonly ZLinkLocationRuntime _locations;
    private readonly ZLinkLocationOptions _options;
    private readonly ZLinkActivationConcurrencyAdmission _admission;

    private SettlementHost(
        SpotCloseHost host,
        ReadyCommitStore store,
        string kind,
        ControllableTimeProvider? time
    )
    {
        _host = host;
        _kind = kind;
        _time = time;
        Store = store;
        _admission = host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).ActivationAdmission;
        _locations = host.Runtime.Services.GetRequiredService<ZLinkLocationRuntime>();
        _options = host.Runtime.Services.GetRequiredService<ZLinkLocationOptions>();
    }

    internal CancellationToken ShutdownStarted => _host.Runtime.DrainAdmission.ShutdownStartedToken;

    internal ReadyCommitStore Store { get; }

    internal TimeSpan RenewInterval => _options.OwnerLeaseRenewInterval;

    internal int ActiveAdmissions => _admission.Active;

    /// <summary>
    /// Without a request that waits for it, the host releases the admission just after the object
    /// has started to serve.
    /// </summary>
    internal async Task WaitForReleasedAdmissionAsync()
    {
        using var deadline = new CancellationTokenSource(TestTimeouts.Hang);
        while (ActiveAdmissions != 0 && !deadline.IsCancellationRequested)
            await Task.Delay(20);
        Assert.Equal(0, ActiveAdmissions);
    }

    private ZLinkAuthorityKey ObjectKey =>
        _kind == "actor"
            ? ZLinkActorAuthorityPayloadCodec.AuthorityKey(Id)
            : ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(Id);

    internal ZLinkStoreKey AuthorityKey =>
        ZLinkProviderLocationRepository.AuthorityMetaKey(ObjectKey);

    internal async Task<bool> HasAuthorityAsync() =>
        await _host.Runtime.Registration.Locations.ResolveStore()!.ReadAuthorityAsync(ObjectKey)
        is ZLinkAuthorityReadResult.Found;

    internal async Task<bool> IsTrackedAsync()
    {
        var lifecycle = _host.Runtime.LocationLifecycle!;
        return _kind == "actor"
            ? await lifecycle.ActorOwnership.OwnsActorAsync(
                ZLinkActorId.FromBoundary(Id, nameof(Id))
            )
            : await lifecycle.SpotLocations.GetTrackedGenerationAsync(
                ZLinkSpotId.FromBoundary(Id, nameof(Id))
            )
                is not null;
    }

    internal Task CloseSpotsAsync() =>
        _host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Catalog.DisposeAsync().AsTask();

    /// <summary>Starts to settle a creation and leaves before its discard fails.</summary>
    internal async Task AbandonSettlementAsync(Exception discardFailure)
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var request = new CancellationTokenSource();
        var wait = _host
            .Runtime.SettleCreationAsync(
                null!,
                null!,
                default,
                async _ =>
                {
                    await release.Task;
                    failed.SetResult();
                    throw discardFailure;
                }
            )
            .WaitAsync(request.Token);
        request.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
        release.SetResult();
        await failed.Task;
        await Task.Delay(50);
    }

    internal bool HasLocalObject =>
        _kind == "actor"
            ? _host.Runtime.TryGetActorState(Id, out var state) && state.Actor is not null
            : _host
                .Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName)
                .Spots.Any(static spot => spot.SpotId == Id);

    internal static Task<SettlementHost> StartAsync(
        string kind,
        ControllableTimeProvider? time = null,
        ControllableTimeProvider? storeTime = null
    ) =>
        StartAsync(
            kind,
            new ReadyCommitStore(
                (storeTime ?? time) is { } clock
                    ? new ZLinkInMemoryLocationStore(clock)
                    : new ZLinkInMemoryLocationStore()
            ),
            time,
            messages: 0
        );

    /// <summary>Starts another run on the same Stores.</summary>
    internal Task<SettlementHost> StartNextAsync(ControllableTimeProvider time) =>
        StartAsync(_kind, Store, time, _messages);

    private static async Task<SettlementHost> StartAsync(
        string kind,
        ReadyCommitStore store,
        ControllableTimeProvider? time,
        int messages
    )
    {
        var host = await SpotCloseHost.StartAsync(
            new SpotCloseFaultStore(store),
            timeProvider: time,
            configureLocations: locations =>
            {
                if (time is null)
                    return;
                // The release wait is 23 seconds, so the host passes it and keeps its lease.
                locations.OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(1);
                locations.OwnerIsolationTimeout = TimeSpan.FromSeconds(48);
            }
        );
        return new SettlementHost(host, store, kind, time) { _messages = messages };
    }

    internal void AssertFirstMessageNotHandled() => Assert.Equal(0, FirstMessageHandled);

    /// <summary>The Store keeps no copy of the message at any time (Location runtime §2).</summary>
    internal void AssertFirstMessageHandledOnce()
    {
        if (_kind != "instance")
            return;
        Assert.Equal(1, FirstMessageHandled);
    }

    internal async Task WaitUntilReleasedAsync()
    {
        using var deadline = new CancellationTokenSource(TestTimeouts.Hang);
        while (await HasAuthorityAsync())
        {
            deadline.Token.ThrowIfCancellationRequested();
            await Task.Delay(20);
        }
    }

    private int FirstMessageHandled =>
        _host.State.InstanceHandlerMarkers.Count(static marker => marker == "message-1");

    // Both targets read the creation clock after the final preparation check, before
    // handing the Ready write to the detached worker. Stop the call at that boundary.
    internal void CancelAtCommitBoundary(CancellationTokenSource request) =>
        _host.Runtime.Registration.CreationDeadlineTimeProvider = new CancelOnReadClock(
            request,
            // Actor also checks its deadline before local activation.
            _kind == "actor"
                ? 2
                : 1
        );

    private sealed class CancelOnReadClock(CancellationTokenSource request, int reads)
        : TimeProvider
    {
        public override DateTimeOffset GetUtcNow()
        {
            if (Interlocked.Decrement(ref reads) == 0)
                request.Cancel();
            return DateTimeOffset.UtcNow;
        }
    }

    internal ZLinkCreationOperationId NewCreationOperation()
    {
        var node = _host.Runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName).Node;
        return new ZLinkCreationOperationId(
            node.RoutingId,
            node.MeshStatus().LifecycleGeneration,
            1,
            42
        );
    }

    internal async Task CreateAtTargetAsync(
        ZLinkCreationOperationId operation,
        CancellationToken token
    )
    {
        var runtime = _host.Runtime;
        var source = runtime.GetSpotNodeRuntime(SpotCloseHost.MeshName);
        var generation = source.Node.MeshStatus().LifecycleGeneration;
        var term = runtime.LocationLifecycle!.CaptureOwnerExecutionTerm();
        var expires = (ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds();
        var contentType = ZLinkEnvelopeCodec.DefaultContentType;
        if (_kind == "actor")
            await source.CreateActorLocalAsync(
                Id,
                SpotCloseHost.ActorType,
                generation,
                operation,
                contentType,
                default,
                expires,
                term,
                token
            );
        else
            await source.CreateUserSpotLocalAsync(
                Id,
                SpotCloseHost.SpotType,
                generation,
                operation,
                contentType,
                default,
                expires,
                term,
                token
            );
    }

    internal async Task<CreatedAs> GetOrCreateAsync(CancellationToken cancellationToken = default)
    {
        if (_kind == "instance")
        {
            var initialized = _host.State.InitializedGenerations.Count;
            _ = await _host
                .Runtime.Services.GetRequiredService<IZLinkSpotClient>()
                .RequestToSpot(Id, new SpotCloseProbeRequest($"message-{++_messages}"))
                .InstanceSpot(SpotCloseHost.InstanceType)
                .InMesh(SpotCloseHost.MeshName)
                // The activation deadline follows the controlled clock, which skips a whole lease.
                .Timeout(_time is null ? TimeSpan.FromSeconds(10) : TimeSpan.FromMinutes(5))
                .Async<SpotCloseInstanceReply>(cancellationToken);
            return _host.State.InitializedGenerations.Count > initialized
                ? CreatedAs.Created
                : CreatedAs.Existing;
        }
        if (_kind == "actor")
            return await _host
                .Runtime.Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(Id, SpotCloseHost.ActorType)
                .InMesh(SpotCloseHost.MeshName)
                .Request(ZLinkMessage.Empty)
                .Timeout(TimeSpan.FromSeconds(10))
                .Async(cancellationToken) switch
            {
                ZLinkActorCreateResult.Created => CreatedAs.Created,
                ZLinkActorCreateResult.Existing => CreatedAs.Existing,
                var other => throw new InvalidOperationException(other.ToString()),
            };
        var created = await _host
            .Manager.GetOrCreate(Id, SpotCloseHost.SpotType)
            .InMesh(SpotCloseHost.MeshName)
            .Timeout(TimeSpan.FromSeconds(10))
            .Async(cancellationToken);
        return created.State switch
        {
            ZLinkSpotCreateState.Created => CreatedAs.Created,
            ZLinkSpotCreateState.Existing => CreatedAs.Existing,
            var other => throw new InvalidOperationException(other.ToString()),
        };
    }

    internal async Task AssertServesAsync()
    {
        if (await RequestAsync() is { } failure)
            Assert.Fail($"The created object does not serve requests: {failure}");
    }

    internal async Task WaitUntilServesAsync()
    {
        using var deadline = new CancellationTokenSource(TestTimeouts.Hang);
        while (await RequestAsync() is { } failure)
        {
            if (deadline.IsCancellationRequested)
                Assert.Fail($"The created object never served a request: {failure}");
            await Task.Delay(20);
        }
    }

    private async Task<Exception?> RequestAsync()
    {
        if (_kind == "actor")
            return await Record.ExceptionAsync(() => _host.GetEntrySpotIdAsync(Id));
        if (_kind == "spot")
            return await _host.RequestAsync(Id) switch
            {
                "handlerReply" => null,
                Exception failure => failure,
                var other => new InvalidOperationException(other?.ToString()),
            };
        return await Record.ExceptionAsync(async () =>
            await _host
                .Runtime.Services.GetRequiredService<IZLinkSpotClient>()
                .RequestToSpot(Id, new SpotCloseProbeRequest("probe"))
                .Timeout(TimeSpan.FromSeconds(5))
                .Async<SpotCloseInstanceReply>()
        );
    }

    internal void CloseAdmission()
    {
        _time!.AdvanceMonotonicWithoutTimers(_options.OwnerLeaseTtl);
        Assert.False(_locations.IsOwnerAdmissionOpen);
    }

    internal async Task RenewAsync(TimeSpan advance)
    {
        var renewed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnRenewed(ZLinkOwnerLeaseRenewal _) => renewed.TrySetResult();
        _locations.OwnerLeaseRenewed += OnRenewed;
        try
        {
            _time!.Advance(advance);
            await renewed.Task.WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            _locations.OwnerLeaseRenewed -= OnRenewed;
        }
    }

    /// <summary>One renewal fails. The Store answers again after it.</summary>
    internal async Task StartStoreOutageAsync()
    {
        Store.Unavailable = true;
        try
        {
            Assert.False(await _locations.RenewOwnerLeaseOnceAsync());
            Assert.False(_locations.IsStoreReachable);
        }
        finally
        {
            Store.Unavailable = false;
        }
    }

    /// <summary>
    /// Repeats the creation until the host has settled the one before, whose request has left.
    /// </summary>
    internal async Task WaitUntilCreatedAsync()
    {
        using var deadline = new CancellationTokenSource(TestTimeouts.Hang);
        while (await Record.ExceptionAsync(() => GetOrCreateAsync()) is { } failure)
        {
            if (deadline.IsCancellationRequested)
                Assert.Fail($"The ID never became free: {failure}");
            await Task.Delay(20);
        }
    }

    // A forced stop can leave the old lease in the Store until its TTL passes.
    internal TimeSpan OwnerLeaseTtl => _options.OwnerLeaseTtl;

    internal async Task LoseLeaseAndReclaimAsync()
    {
        var lost = _locations.OwnerToken;
        // Release the lease in the Store so rule 1 discards and the next attempt claims a new token.
        await _locations.Store.ReleaseOwnerLeaseAsync(lost);
        await RenewAsync(host_renew: true);
        Assert.NotEqual(lost, _locations.OwnerToken);

        async Task RenewAsync(bool host_renew)
        {
            _ = host_renew;
            var renewed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            void OnRenewed(ZLinkOwnerLeaseRenewal _) => renewed.TrySetResult();
            _locations.OwnerLeaseRenewed += OnRenewed;
            try
            {
                _time!.Advance(_options.OwnerLeaseRenewInterval);
                await renewed.Task.WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                _locations.OwnerLeaseRenewed -= OnRenewed;
            }
        }
    }

    internal Task DrainDiscardedAsync() =>
        _locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None).AsTask();

    internal async Task BeginReleaseWaitAsync() =>
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            (await Assert.ThrowsAsync<ZLinkFrameworkException>(() => GetOrCreateAsync())).Kind
        );

    internal void PassReleaseWait()
    {
        var releaseWait = ZLinkLocationTimeRules.ReleaseWait(_options);
        _time!.AdjustUtc(releaseWait);
        _time.AdvanceMonotonicWithoutTimers(releaseWait);
    }

    internal Task<ZLinkFrameworkTerminationResult> ShutdownAsync(TimeSpan deadline) =>
        _host
            .Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync(deadline)
            .AsTask();

    internal Task StopAsync() => _host.StopAsync();

    public ValueTask DisposeAsync()
    {
        Store.FailTerminalReads(0);
        return _host.DisposeAsync();
    }
}

/// <summary>Scripts the next Ready commit and the reads that ask for its result.</summary>
internal sealed class ReadyCommitStore(IZLinkLocationStore inner) : IZLinkLocationStore
{
    internal delegate Task<ZLinkStoreWriteResult> ReadyCommit(
        Func<Task<ZLinkStoreWriteResult>> apply,
        CancellationToken cancellationToken
    );

    private ReadyCommit? _onReadyCommit;
    private ReadyCommit? _onReserve;
    private TaskCompletionSource? _nextAuthorityRead;
    private volatile bool _unavailable;
    private int _terminalReadsToFail;
    private readonly SemaphoreSlim _failedTerminalReads = new(0);

    internal Func<CancellationToken, Task>? BeforeAbort { get; set; }

    internal ReadyCommit? OnReadyCommit
    {
        set => Volatile.Write(ref _onReadyCommit, value);
    }

    /// <summary>Scripts the next write that reserves an ID.</summary>
    internal ReadyCommit? OnReserve
    {
        set => Volatile.Write(ref _onReserve, value);
    }

    /// <summary>Completes after the next read of an object's authority.</summary>
    internal TaskCompletionSource? NextAuthorityRead
    {
        set => Volatile.Write(ref _nextAuthorityRead, value);
    }

    /// <summary>Runs before each read of an object's authority.</summary>
    internal Func<Task>? BeforeAuthorityRead { get; set; }

    /// <summary>Runs after each read, before its caller has the answer.</summary>
    internal Action<ZLinkStoreKey>? OnRead { get; set; }

    internal bool Unavailable
    {
        set => _unavailable = value;
    }

    private void ThrowIfUnavailable()
    {
        if (_unavailable)
            throw new TimeoutException("The Store is unavailable.");
    }

    internal void FailTerminalReads(int count) => Volatile.Write(ref _terminalReadsToFail, count);

    internal async Task WaitForFailedTerminalReadsAsync(int count)
    {
        while (count-- > 0)
            Assert.True(
                await _failedTerminalReads.WaitAsync(TestTimeouts.Hang),
                "Nobody asks the Store for the result any more."
            );
    }

    public async ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        if (
            key.Value.StartsWith("creation-terminal\0", StringComparison.Ordinal)
            && Volatile.Read(ref _terminalReadsToFail) > 0
        )
        {
            Interlocked.Decrement(ref _terminalReadsToFail);
            _failedTerminalReads.Release();
            throw new TimeoutException("The Store read was lost.");
        }
        ThrowIfUnavailable();
        if (
            BeforeAuthorityRead is { } before
            && key.Value.StartsWith("authority\0", StringComparison.Ordinal)
        )
            await before();
        var result = await inner.ReadAsync(key, cancellationToken);
        if (key.Value.StartsWith("authority\0", StringComparison.Ordinal))
            Interlocked.Exchange(ref _nextAuthorityRead, null)?.TrySetResult();
        OnRead?.Invoke(key);
        return result;
    }

    public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ThrowIfUnavailable();
        // Two writes keep the authority and change capacity. Reserve only takes capacity, and Ready
        // gives the reserved part back.
        var capacity = request.Mutations.OfType<ZLinkStoreMutation.Add>().ToArray();
        if (
            BeforeAbort is { } beforeAbort
            && capacity.Any(static add => add.Delta < 0)
            && request.Mutations.Any(static change =>
                change is ZLinkStoreMutation.Delete delete
                && delete.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
            )
        )
            await beforeAbort(cancellationToken);
        if (
            capacity.Length != 0
            && request.Mutations.Any(static mutation =>
                mutation is ZLinkStoreMutation.Put put
                && put.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
            )
        )
        {
            var script = capacity.Any(static add => add.Delta < 0)
                ? Interlocked.Exchange(ref _onReadyCommit, null)
                : Interlocked.Exchange(ref _onReserve, null);
            if (script is not null)
                return await script(
                    () => inner.WriteAsync(request, CancellationToken.None).AsTask(),
                    cancellationToken
                );
        }
        return await inner.WriteAsync(request, cancellationToken);
    }

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ThrowIfUnavailable();
        return inner.ScanAsync(request, cancellationToken);
    }
}
