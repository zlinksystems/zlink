using System.Reflection;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests;

public sealed class SingleDealerFoundationTests
{
    [Fact]
    public async Task SubmitFailureMapper_MapsEMsgSizeToRejected()
    {
        await using var context = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router = context.CreateRouterSocket();
        await using var dealer = context.CreateDealerSocket();

        router.SetRoutingId(RoutingId.From("router-emsgsize"));
        router.Options.MaxMessageSize = 64;
        router.Bind("tcp://127.0.0.1:*");
        var endpoint = router.Options.LastEndpoint;

        dealer.SetRoutingId(RoutingId.From("dealer-emsgsize"));
        dealer.Options.Immediate = true;
        dealer.Options.Linger = TimeSpan.Zero;
        using var monitor = dealer.MonitorOpen(SocketEvent.ConnectionReady);
        dealer.Connect(endpoint);

        // Wait until the peer handshake advertises router's MaxMessageSize=64 to dealer.
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        var ready = false;
        while (DateTime.UtcNow < deadline)
        {
            if (monitor.Recv(RecvFlags.DontWait) is { Event: MonitorEventType.ConnectionReady })
            {
                ready = true;
                break;
            }
            await Task.Delay(10);
        }
        Assert.True(ready, "DEALER did not reach ConnectionReady.");

        ZlinkSubmitException? caught = null;
        var payload = new byte[512];
        try
        {
            using var message = Message.From(payload);
            await dealer.Send().Message(message).Async().EnsureAcceptedAsync();
        }
        catch (ZlinkSubmitException ex)
        {
            caught = ex;
        }

        Assert.NotNull(caught);
        Assert.True(caught!.IsMessageTooLarge);

        var mapped = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateClientServerSubmitException(caught, "ClientServer send")
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Rejected, mapped.Kind);
        Assert.Equal(ZLinkRetryAdvice.DoNotRetry, mapped.RetryAdvice);

        var sharedMapped = ZLinkSubmitFailureMapper.CreateException(caught, "Session send");
        Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, sharedMapped.Kind);
    }

    [Fact]
    public async Task MonitorEventMapping_PreservesConnectionId()
    {
        await using var context = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var router = context.CreateRouterSocket();
        await using var dealer = context.CreateDealerSocket();

        router.SetRoutingId(RoutingId.From("router-connid"));
        using var routerMonitor = router.MonitorOpen(SocketEvent.ConnectionReady);
        router.Bind("tcp://127.0.0.1:*");
        var endpoint = router.Options.LastEndpoint;

        dealer.SetRoutingId(RoutingId.From("dealer-connid"));
        dealer.Options.Linger = TimeSpan.Zero;
        dealer.Connect(endpoint);

        MonitorEvent? observed = null;
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (DateTime.UtcNow < deadline)
        {
            if (
                routerMonitor.Recv(RecvFlags.DontWait) is
                { Event: MonitorEventType.ConnectionReady } evt
            )
            {
                observed = evt;
                break;
            }
            await Task.Delay(10);
        }

        Assert.NotNull(observed);
        Assert.True(observed!.ConnectionId > 0);

        var mapped = observed.ToFramework();
        Assert.Equal(observed.ConnectionId, mapped.ConnectionId);
        Assert.Equal(observed.Flags, mapped.Flags);
        Assert.Equal(observed.RemoteAddr, mapped.RemoteAddr);
    }

    [Fact]
    public async Task LocationRuntime_FiresOwnerAdmissionChangedFalseAtFencingDeadline_WhileStoreRenewHangs()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryLocationRepository(time);
        var store = new HangingRenewLocationStore(backing);
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseTtl = TimeSpan.FromSeconds(10),
            OwnerLeaseFencingMargin = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewInterval = TimeSpan.FromSeconds(2),
            OwnerLeaseRenewTimeout = TimeSpan.FromSeconds(2),
        };
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        var transitions = new System.Collections.Concurrent.ConcurrentQueue<bool>();
        var opened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var fenced = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reopened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var seenFenced = 0;

        runtime.OwnerAdmissionChanged += open =>
        {
            transitions.Enqueue(open);
            if (open)
            {
                opened.TrySetResult();
                if (Volatile.Read(ref seenFenced) != 0)
                    reopened.TrySetResult();
            }
            else
            {
                Volatile.Write(ref seenFenced, 1);
                fenced.TrySetResult();
            }
        };

        await runtime.StartAsync(RoutingId.From("owner-fence-test"));
        try
        {
            await opened.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(runtime.IsOwnerAdmissionOpen);

            // Hang RenewOwnerLeaseAsync indefinitely (ignoring CancellationToken).
            store.HangNextRenew();
            time.Advance(TimeSpan.FromSeconds(2));
            await store.RenewEntered.WaitAsync(TimeSpan.FromSeconds(5));

            // Advance past the 8s fencing deadline while the Store call is still hung.
            time.Advance(TimeSpan.FromSeconds(6.5));
            await fenced.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(runtime.IsOwnerAdmissionOpen);
            Assert.False(store.RenewReleased);

            // Release the hung call and perform a fresh renewal to verify recovery notification.
            store.ReleaseHang();
            var renewed = await runtime.RenewOwnerLeaseOnceAsync();
            Assert.True(renewed);
            await reopened.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(runtime.IsOwnerAdmissionOpen);
            Assert.Equal(new[] { true, false, true }, transitions.ToArray());
        }
        finally
        {
            store.ReleaseHang();
            await runtime.StopAsync();
        }
    }

    private sealed class HangingRenewLocationStore(ZLinkInMemoryLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _hangNext;
        private readonly TaskCompletionSource _hangGate = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _renewEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public Task RenewEntered => _renewEntered.Task;
        public bool RenewReleased => _hangGate.Task.IsCompleted;

        public void HangNextRenew() => Volatile.Write(ref _hangNext, 1);

        public void ReleaseHang()
        {
            Volatile.Write(ref _hangNext, 0);
            _hangGate.TrySetResult();
        }

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override async ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Volatile.Read(ref _hangNext) != 0)
            {
                _renewEntered.TrySetResult();
                await _hangGate.Task.ConfigureAwait(false);
            }
            return await inner
                .RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken)
                .ConfigureAwait(false);
        }

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);
    }
}
