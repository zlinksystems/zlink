using Xunit;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ObjectCreationOrderingContractTests
{
    [Fact]
    public async Task Local_discard_slots_order_next_creation_and_leave_zero_slots_after_many_ids()
    {
        var store = new ZLinkInMemoryLocationStore();
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(20),
            OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(2),
            OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(40),
        };
        await using var runtime = new ZLinkLocationRuntime(options, store);

        for (var i = 0; i < 64; i++)
        {
            var key = ZLinkAuthorityKeyCodec.EncodeActor($"actor-{i}");
            var handle = runtime.BeginLocalDiscard(key);
            Assert.Equal(1, runtime.LocalDiscardSlotCount);

            var waitTask = runtime.AwaitLocalDiscardAsync(key, CancellationToken.None).AsTask();
            Assert.False(waitTask.IsCompleted);

            handle.Dispose();
            await waitTask;
            Assert.Equal(0, runtime.LocalDiscardSlotCount);
        }
    }

    [Fact]
    public async Task Registered_discard_orders_recreation_until_local_detach_even_when_app_callback_blocks()
    {
        var store = new ZLinkInMemoryLocationStore();
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(20),
            OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(2),
            OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(40),
        };
        await using var runtime = new ZLinkLocationRuntime(options, store);
        var execution = new ZLinkActorRuntimeState("actor-ordered");
        var key = ZLinkAuthorityKeyCodec.EncodeActor(execution.ActorId);

        var discardEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseAppCallback = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        runtime.DiscardExecutionsAsync = async executions =>
        {
            if (executions.Contains(execution))
            {
                discardEntered.TrySetResult();
                await releaseAppCallback.Task.ConfigureAwait(false);
            }
        };

        var discardTask = runtime
            .DiscardExecutionsAndWaitAsync(new HashSet<object> { execution })
            .AsTask();
        await discardEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // 1. Discard is decided and local registration has not detached yet: same-ID creation waits.
        var waitTask = runtime.AwaitLocalDiscardAsync(key, CancellationToken.None).AsTask();
        Assert.False(waitTask.IsCompleted);
        Assert.Equal(1, runtime.LocalDiscardSlotCount);

        // 2. Detaching local registration unblocks the new creation even while the app callback
        //    inside DiscardExecutionsAsync stays blocked.
        await runtime.MarkLocalDetachedAsync(execution);
        await waitTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(discardTask.IsCompleted);
        Assert.Equal(0, runtime.LocalDiscardSlotCount);

        releaseAppCallback.TrySetResult();
        await discardTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, runtime.LocalDiscardSlotCount);
    }

    [Fact]
    public async Task Registered_discard_completes_local_detach_slot_even_when_cleanup_fails()
    {
        var store = new ZLinkInMemoryLocationStore();
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(20),
            OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(2),
            OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(40),
        };
        var runtime = new ZLinkLocationRuntime(options, store);
        var execution = new ZLinkActorRuntimeState("actor-fail-detach");
        var key = ZLinkAuthorityKeyCodec.EncodeActor(execution.ActorId);

        var failCleanup = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        runtime.DiscardExecutionsAsync = async _ =>
        {
            await failCleanup.Task.ConfigureAwait(false);
            throw new InvalidOperationException("simulated discard failure");
        };

        try
        {
            var discardTask = runtime
                .DiscardExecutionsAndWaitAsync(new HashSet<object> { execution })
                .AsTask();
            var waitTask = runtime.AwaitLocalDiscardAsync(key, CancellationToken.None).AsTask();
            Assert.False(waitTask.IsCompleted);

            failCleanup.TrySetResult();
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                discardTask.WaitAsync(TimeSpan.FromSeconds(5))
            );
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                waitTask.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(0, runtime.LocalDiscardSlotCount);
        }
        finally
        {
            try
            {
                await runtime.DisposeAsync();
            }
            catch (InvalidOperationException) { }
        }
    }
}
