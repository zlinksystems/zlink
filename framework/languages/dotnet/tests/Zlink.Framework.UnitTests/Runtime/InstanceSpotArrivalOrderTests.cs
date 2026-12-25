using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Location runtime §7.1: one source sends to a cold Instance Spot and then, once it sees Ready, on
/// the Ready route. The Spot handles its messages in the order in which they arrived.
/// </summary>
public sealed class InstanceSpotArrivalOrderTests
{
    private const string SpotId = "ordered";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(20);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task A_message_that_joined_the_activation_runs_before_the_ready_route(bool sameNode) =>
        SecondMessageRunsBeforeTheReadyRouteAsync(joins: true, sameNode);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task A_message_that_missed_the_activation_runs_before_the_ready_route(bool sameNode) =>
        SecondMessageRunsBeforeTheReadyRouteAsync(joins: false, sameNode);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Messages_sent_during_the_activation_run_in_order(bool sameNode)
    {
        var shared = new ZLinkInMemoryProviderLocationStore();
        await using var host = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var remote = sameNode ? null : await StartCallerAsync(shared);
        using var limit = new CancellationTokenSource(Limit);
        if (remote is not null)
            await remote.WaitForPeerAsync(host, limit.Token);
        var initializing = Signal();
        var initialize = Signal();
        host.State.StoredMarker = "initial";
        host.State.OnReinitialize = _ =>
        {
            initializing.TrySetResult();
            return initialize.Task;
        };
        var sent = Enumerable.Range(0, 32).Select(static index => $"{index}").ToArray();
        foreach (var marker in sent)
            await (remote ?? host).SendInstanceAsync(SpotId, marker);
        await initializing.Task.WaitAsync(limit.Token);
        initialize.SetResult();

        while (host.State.InstanceHandlerMarkers.Count < sent.Length)
            await Task.Delay(TimeSpan.FromMilliseconds(5), limit.Token);
        Assert.Equal(string.Join(' ', sent), string.Join(' ', host.State.InstanceHandlerMarkers));
    }

    private static async Task SecondMessageRunsBeforeTheReadyRouteAsync(bool joins, bool sameNode)
    {
        var shared = new ZLinkInMemoryProviderLocationStore();
        await using var owner = await SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared));
        await using var remote = sameNode ? null : await StartCallerAsync(shared);
        var caller = remote ?? owner;
        using var limit = new CancellationTokenSource(Limit);
        if (remote is not null)
            await remote.WaitForPeerAsync(owner, limit.Token);
        ZLinkSpotActivation? spot = null;
        var initializing = Signal();
        var initialize = Signal();
        var reading = Signal();
        var read = Signal();
        owner.State.StoredMarker = "initial";
        owner.State.OnInstanceConstructed = context =>
        {
            if (context.SpotId == SpotId)
                spot = Assert.IsType<ZLinkInstanceSpotActivation>(context);
        };

        if (joins)
        {
            owner.State.OnReinitialize = _ =>
                initializing.TrySetResult() ? initialize.Task : Task.CompletedTask;
            var first = caller.RequestInstanceAsync(SpotId, "a", Limit);
            await initializing.Task.WaitAsync(limit.Token);
            await caller.SendInstanceAsync(SpotId, "b");
            await ArrivedAsync();
            // While the first handler runs, only the joined message can read the authority. The
            // handler waits for that read, or for the message in the queue if nothing is read.
            owner.State.OnInstanceHandler = async _ =>
            {
                owner.State.OnInstanceHandler = null;
                await UntilAsync(() =>
                    reading.Task.IsCompleted || spot!.HasPendingCreationIntent
                );
            };
            owner.Store.HoldAfterPut = true;
            owner.Store.HoldNextPutFor = SpotId;
            initialize.SetResult();
            await owner.Store.PutHeld.Task.WaitAsync(limit.Token);
            HoldNextRead();
            owner.Store.ReleasePut.SetResult();
            await first;
            await UntilAsync(() => reading.Task.IsCompleted || Handled().Contains("b"));
        }
        else
        {
            await caller.RequestInstanceAsync(SpotId, "a", Limit);
            await ArrivedAsync();
            HoldNextRead();
            // The source read the authority before Ready.
            var signal = new SpotCloseProbeSignal("b");
            var codecs = caller.Runtime.Registration.Codecs;
            await caller.Runtime.ActivateInstanceSpotAsync(
                new InstanceSpotIntentAddress(
                    SpotCloseHost.MeshName,
                    SpotCloseHost.InstanceType,
                    SpotId
                ),
                ZLinkClientCallCodec.EncodeEnvelopeParts(
                    ZLinkClientCallCodec.CreateEnvelope(
                        TimeProvider.System,
                        ZLinkMessageKind.Command,
                        SpotCloseHost.MeshName,
                        ZLinkMessageNameResolver.ResolveFromMessage(signal)
                    ),
                    signal,
                    codecs
                ),
                request: false,
                Limit,
                metadata: null,
                limit.Token
            );
            await reading.Task.WaitAsync(limit.Token);
            Assert.Equal("a", string.Join(' ', Handled()));
        }

        // A joined message that read nothing leaves no read to hold for the next one.
        owner.Store.BeforeRead = null;
        // Both Spots are Ready, so these two take the same route.
        await caller.SendInstanceAsync(SpotId, "c");
        await ArrivedAsync();
        await spot!.PendingApplicationCompletion.WaitAsync(limit.Token);
        read.SetResult();
        await UntilAsync(() => Handled().Length == 3);

        Assert.Equal("a b c", string.Join(' ', Handled()));

        // One connection carries every message of the source, so what it sent before has arrived.
        async Task ArrivedAsync() => await caller.RequestInstanceAsync("other", "other", Limit);

        void HoldNextRead() =>
            owner.Store.BeforeRead = key =>
                key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                && key.Value.EndsWith("\0" + SpotId, StringComparison.Ordinal)
                && reading.TrySetResult()
                    ? read.Task
                    : Task.CompletedTask;

        string[] Handled() =>
            [.. owner.State.InstanceHandlerMarkers.Where(static marker => marker != "other")];

        async Task UntilAsync(Func<bool> condition)
        {
            while (!condition())
                await Task.Delay(TimeSpan.FromMilliseconds(5), limit.Token);
        }
    }

    private static Task<SpotCloseHost> StartCallerAsync(
        ZLinkInMemoryProviderLocationStore shared
    ) => SpotCloseHost.StartAsync(new SpotCloseFaultStore(shared), clientOnly: true);

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}
