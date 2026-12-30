using Xunit;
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
}
