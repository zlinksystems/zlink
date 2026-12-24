using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

public sealed partial class LocationRuntimeTests
{
    // Location runtime §5.1: while the admission deadline has not passed during the outage, the
    // host confirms its objects without closing their gates.
    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task LateRenewal_BeforeAdmissionDeadline_KeepsAcceptingRequests(
        bool lateReply,
        bool confirmationFails
    )
    {
        const string actorId = "late-renewal-actor";
        var wait = TimeSpan.FromSeconds(5);
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        await using var host = await DiscardedAuthorityHost.Start(store, time);
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(host.Runtime.TryGetActorState(actorId, out var actor));
        var observed = new List<string>();
        await ObserveAsync("before");

        if (lateReply)
        {
            store.HoldRenew = true;
            var late = host.Locations.RenewOwnerLeaseOnceAsync().AsTask();
            await store.RenewStarted.Task.WaitAsync(wait);
            time.Advance(
                new ZLinkLocationOptions().OwnerLeaseRenewTimeout + TimeSpan.FromMilliseconds(1)
            );
            Assert.False(await late.WaitAsync(wait));
            store.HoldRenew = false;
            store.ReleaseRenew.TrySetResult();
        }
        else
        {
            store.Fail = true;
            Assert.False(await host.Locations.RenewOwnerLeaseOnceAsync());
            store.Fail = false;
        }
        Assert.Contains(actor, host.Locations.GetHealthSnapshot().StoreOutage!.Executions);
        await ObserveAsync("after-late-renewal");

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reads = 0;
        store.BeforeAuthorityRead = async () =>
        {
            if (Interlocked.Increment(ref reads) != 1)
                return;
            started.TrySetResult();
            await release.Task;
            if (confirmationFails)
                throw new TimeoutException("Confirmation read lost its reply.");
        };
        var renewal = host.Locations.RenewOwnerLeaseOnceAsync().AsTask();
        try
        {
            await started.Task.WaitAsync(wait);
            await ObserveAsync("confirming");
        }
        finally
        {
            release.TrySetResult();
        }
        Assert.True(await renewal.WaitAsync(wait));
        await ObserveAsync("after-confirmation");
        Assert.True(await host.Locations.RenewOwnerLeaseOnceAsync());
        await ObserveAsync("after-next-renewal");

        Assert.True(
            observed.All(line => line.EndsWith("accepted", StringComparison.Ordinal)),
            string.Join(Environment.NewLine, observed)
        );

        async Task ObserveAsync(string step)
        {
            var health = host.Locations.GetHealthSnapshot();
            var state =
                $"@@830 {step}: admissionOpen={health.AdmissionOpen}"
                + $" outage={health.StoreOutage is not null} status={actor.ExecutionStatus} -> ";
            try
            {
                await host
                    .Provider.GetRequiredService<IZLinkActorClient>()
                    .RequestToActor(actorId, step)
                    .Timeout(wait)
                    .Async<OutageExecutionReply>();
                observed.Add(state + "accepted");
            }
            catch (ZLinkFrameworkException error)
            {
                observed.Add($"{state}{error.Kind}: {error.Message}");
            }
        }
    }
}
