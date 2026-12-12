using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Contracts.Handlers;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Locations.Redis;
using Zlink.NetworkSync.Server;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Interop;

public sealed class ReconnectTests
{
    private const string Mesh = "interop";
    private const string MatchType = "match";
    private const string PlayerType = "player";
    private const string Stream = "players";

    [Fact]
    public async Task ReconnectContinuesActionsAndRestartsFromSnapshot()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = deadline.Token;
        var fixture = new ReconnectFixture();
        var settings = new MatchSettings(20, fixture.Clock);
        var prefix = $"network-sync-reconnect:{Guid.NewGuid():N}:";
        await using var matchNode = await StartAsync(
            prefix,
            fixture,
            options =>
                options
                    .AddRouteMesh(Mesh)
                    .SetRoutingIdPrefix("match")
                    .Listen("tcp://127.0.0.1:0")
                    .Objects()
                    .Server()
                    .AddEntrySpot<ReconnectEntry>()
                    .AddActorFactory<TestPlayer, ReconnectPlayerFactory>(
                        PlayerType,
                        f => f.DisableRelocation()
                    )
                    .AddSpotFactory<ReconnectMatch>(
                        MatchType,
                        f =>
                            f.ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide).DisableRelocation()
                    ),
            ct
        );
        var spot = await matchNode
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(MatchSettings.MatchId, MatchType)
            .InMesh(Mesh)
            .Async(ct);
        Assert.NotEqual(ZLinkSpotCreateState.Rejected, spot.State);

        await using var sessionNode = await StartAsync(
            prefix,
            fixture,
            options =>
            {
                options
                    .AddRouteMesh(Mesh)
                    .SetRoutingIdPrefix("session")
                    .Listen("tcp://127.0.0.1:0")
                    .Objects()
                    .Client();
                options
                    .AddStreamNode(Stream)
                    .Bind("tcp://127.0.0.1:0")
                    .EnableActorDispatch()
                    .AddSession<ReconnectSession>();
            },
            ct
        );
        await WaitForPeerAsync(matchNode, ct);
        await WaitForPeerAsync(sessionNode, ct);

        var oldConnector = CreateConnector(sessionNode);
        var oldSnapshots = new List<ReceivedObjects<int>>();
        using var oldClient = NewClient(oldConnector, oldSnapshots, fixture);
        var pongSeen = false;
        using var pongHandler = oldConnector.On<NetworkSyncPongV1>(
            NetworkSyncPackets.Pong,
            (_, _) =>
            {
                pongSeen = true;
                return ValueTask.CompletedTask;
            }
        );
        await oldConnector.Connect.Async(ct);
        Assert.True(oldConnector.IsConnected);
        await oldConnector.Send(new ReconnectJoin()).Async(ct);
        await PumpDispatchUntilAsync(oldConnector, fixture, () => fixture.JoinCount == 1, ct);
        await oldClient.Advance(TimeSpan.Zero, 0, ct);
        fixture.ClientNow = settings.Clock.Now + 2_000;
        await PumpDispatchUntilAsync(oldConnector, fixture, () => pongSeen, ct);
        await AdvanceToAsync(oldConnector, fixture, oldSnapshots, settings.Clock, 3, ct);
        const ulong lastAction = 2;
        ulong lastAppliedTick = 0;
        for (ulong action = 0; action <= lastAction; action++)
        {
            settings.Clock.Set(settings.Clock.Now + 50_000);
            fixture.ClientNow = settings.Clock.Now + 2_000;
            var sentAt = fixture.ClientNow;
            oldClient.Fire((int)action);
            Assert.True((await oldClient.Advance(action == 0 ? TimeSpan.Zero : TimeSpan.FromMilliseconds(52.5),
                (int)action, ct)).HasState);
            if (action == 0)
                Assert.True(oldClient.Objects.TryGet(new NetworkSyncObjectId(0), out var ready) && !ready.IsHolding);
            await PumpDispatchUntilAsync(
                oldConnector,
                fixture,
                () =>
                    fixture.Packets.Count(packet => packet == NetworkSyncPackets.Input)
                    > (int)action,
                ct
            );
            await oldConnector.Send(new ReconnectBarrier()).Async(ct);
            await PumpDispatchUntilAsync(
                oldConnector,
                fixture,
                () => fixture.Barriers > (int)action,
                ct
            );
            await PumpSimulationUntilAsync(
                oldConnector,
                fixture,
                oldSnapshots,
                settings.Clock,
                () => oldSnapshots.Any(s => s.InputFeedback?.T1Us == sentAt),
                ct
            );
            var accepted = oldSnapshots.Last(s => s.InputFeedback?.T1Us == sentAt);
            Assert.True(
                accepted.InputFeedback!.Disposition == InputDisposition.Accepted,
                $"target={accepted.InputFeedback.TargetTick}, margin={accepted.InputFeedback.ArrivalMarginUs}, "
                    + $"snapshot={accepted.Anchor.Tick}, clock={settings.Clock.Now}, client={fixture.ClientNow}"
            );
            Assert.Equal(action, accepted.LastActionId);
            var targetTick = accepted.InputFeedback.TargetTick;
            await PumpSimulationUntilAsync(
                oldConnector,
                fixture,
                oldSnapshots,
                settings.Clock,
                () =>
                    oldSnapshots.Any(s =>
                        s.Anchor.Tick >= targetTick && s.LastAppliedInputTick == targetTick
                    ),
                ct
            );
            lastAppliedTick = targetTick;
        }

        await oldConnector.DisposeAsync();
        oldClient.Dispose();
        await PumpServerAsync(fixture, () => fixture.DisconnectCount == 1, ct);
        await PumpServerAsync(
            fixture,
            () => fixture.DisconnectedSessions.Contains(fixture.FirstSessionId!),
            ct
        );
        await PumpServerAsync(
            fixture,
            () => fixture.FirstSessionContext?.Actors.Bound.Count == 0,
            ct
        );
        await PumpServerAsync(fixture, () => fixture.DisconnectErrors.Count == 1, ct);
        Assert.Single(fixture.DisconnectedSessions);
        Assert.Single(fixture.DisconnectErrors);
        Assert.Empty(fixture.UnexpectedErrors);

        // Advance while disconnected; snapshots record fallback use and the tick of the last applied input.
        settings.Clock.Set(settings.Clock.Now + 250_000);
        var newConnector = CreateConnector(sessionNode);
        var newSnapshots = new List<ReceivedObjects<int>>();
        using var newClient = NewClient(newConnector, newSnapshots, fixture);
        await newConnector.Connect.Async(ct);
        await PumpServerAsync(fixture, () => fixture.ConnectedSessions.Count == 2, ct);
        Assert.True(newConnector.IsConnected);
        Assert.NotEqual(fixture.FirstSessionId, fixture.ConnectedSessions.ElementAt(1));
        await newConnector.Send(new ReconnectJoin()).Async(ct);
        await PumpDispatchUntilAsync(newConnector, fixture, () => fixture.BindCount == 2, ct);

        // Before the first new snapshot, the fresh client has no clock/sample buffer and cannot submit.
        await StartClientClockAsync(newConnector, newClient, fixture, settings.Clock, ct);
        await PumpSimulationUntilAsync(
            newConnector,
            fixture,
            newSnapshots,
            settings.Clock,
            () => newSnapshots.Count > 0,
            ct
        );
        var restart = newSnapshots[0];
        Assert.True(restart.UsedFallbackInput);
        Assert.Equal(lastAppliedTick, restart.LastAppliedInputTick);
        Assert.Null(restart.InputFeedback);
        Assert.Equal(oldSnapshots[^1].Anchor.Epoch, restart.Anchor.Epoch);
        await PumpSimulationUntilAsync(
            newConnector,
            fixture,
            newSnapshots,
            settings.Clock,
            () => HasDistinctSnapshots(newSnapshots, 0),
            ct
        );
        // Buffer clearing on reconnect is checked deterministically by ReconnectLifecycleTests; a fresh
        // client starts empty, and whether one or two snapshots arrived before readiness depends on timing.
        await newConnector.Send(new ReconnectBarrier()).Async(ct);
        await PumpDispatchUntilAsync(newConnector, fixture, () => fixture.Barriers == 4, ct);
        Assert.Equal(3, fixture.Packets.Count(packet => packet == NetworkSyncPackets.Input));
        var resumedAt = fixture.ClientNow;
        newClient.Fire(7);
        var resumedFrame = await newClient.Advance(TimeSpan.Zero, 0, ct);
        Assert.True(resumedFrame.HasState,
            $"Reconnect snapshots {newSnapshots[0].Anchor.Tick}..{newSnapshots[^1].Anchor.Tick}, client={fixture.ClientNow}.");
        await newConnector.Send(new ReconnectBarrier()).Async(ct);
        await PumpDispatchUntilAsync(newConnector, fixture, () => fixture.Barriers == 5, ct);
        await PumpDispatchUntilAsync(
            newConnector,
            fixture,
            () => fixture.Packets.Count(packet => packet == NetworkSyncPackets.Input) == 4,
            ct
        );
        await PumpSimulationUntilAsync(
            newConnector,
            fixture,
            newSnapshots,
            settings.Clock,
            () => newSnapshots.Any(s => s.InputFeedback?.T1Us == resumedAt),
            ct
        );
        var resumed = newSnapshots.Last(s => s.InputFeedback?.T1Us == resumedAt);
        Assert.True(
            resumed.InputFeedback!.Disposition == InputDisposition.Accepted,
            $"target={resumed.InputFeedback.TargetTick}, margin={resumed.InputFeedback.ArrivalMarginUs}, "
                + $"snapshot={resumed.Anchor.Tick}, clock={settings.Clock.Now}, client={fixture.ClientNow}"
        );
        Assert.Equal(lastAction + 1, resumed.LastActionId);
        Assert.Equal(1, fixture.DisconnectCount);
        var reconnectingSeen = false;
        var reconnected = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var connectionState = newConnector.OnConnectionStateChanged(
            (change, _) =>
            {
                if (change.Current == ZlinkStreamConnectionState.Reconnecting)
                    reconnectingSeen = true;
                else if (reconnectingSeen && change.Current == ZlinkStreamConnectionState.Connected)
                    reconnected.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        await newConnector.Send(new ReconnectDrop()).Async(ct);
        await PumpDispatchUntilAsync(
            newConnector,
            fixture,
            () =>
                reconnectingSeen
                && reconnected.Task.IsCompleted
                && fixture.ConnectedSessions.Count == 3,
            ct
        );
        await PumpServerAsync(fixture, () => fixture.DisconnectCount == 2, ct);
        await PumpServerAsync(
            fixture,
            () => fixture.SessionContexts.ElementAt(1).Actors.Bound.Count == 0,
            ct
        );
        var snapshotCountBeforeReconnect = newSnapshots.Count;
        Assert.Empty(newClient.Objects);
        await newConnector.Send(new ReconnectJoin()).Async(ct);
        await PumpDispatchUntilAsync(newConnector, fixture, () => fixture.BindCount == 3, ct);
        await StartClientClockAsync(newConnector, newClient, fixture, settings.Clock, ct);
        await PumpSimulationUntilAsync(
            newConnector,
            fixture,
            newSnapshots,
            settings.Clock,
            () => newSnapshots.Count > snapshotCountBeforeReconnect,
            ct
        );
        var firstReconnectedSnapshot = newSnapshots[snapshotCountBeforeReconnect];
        await PumpSimulationUntilAsync(
            newConnector,
            fixture,
            newSnapshots,
            settings.Clock,
            () => HasDistinctSnapshots(newSnapshots, snapshotCountBeforeReconnect),
            ct
        );

        var inputCountBeforeReconnectSend = fixture.Packets.Count(
            packet => packet == NetworkSyncPackets.Input
        );
        var sameClientResumedAt = fixture.ClientNow;
        newClient.Fire(9);
        Assert.True((await newClient.Advance(TimeSpan.Zero, 0, ct)).HasState);
        Assert.True(newClient.Objects.TryGet(new NetworkSyncObjectId(0), out var reconnectedPair));
        Assert.True(reconnectedPair.IsHolding);
        await newConnector.Send(new ReconnectBarrier()).Async(ct);
        await PumpDispatchUntilAsync(newConnector, fixture, () => fixture.Barriers == 6, ct);
        await PumpDispatchUntilAsync(
            newConnector,
            fixture,
            () =>
                fixture.Packets.Count(packet => packet == NetworkSyncPackets.Input)
                > inputCountBeforeReconnectSend,
            ct
        );
        await PumpSimulationUntilAsync(
            newConnector,
            fixture,
            newSnapshots,
            settings.Clock,
            () => newSnapshots.Any(s => s.InputFeedback?.T1Us == sameClientResumedAt),
            ct
        );
        var sameClientResumed = newSnapshots.Last(s =>
            s.InputFeedback?.T1Us == sameClientResumedAt
        );
        Assert.Equal(
            firstReconnectedSnapshot.LastActionId!.Value + 1,
            sameClientResumed.LastActionId
        );
        await newConnector.DisposeAsync();
        await PumpServerAsync(fixture, () => fixture.DisconnectCount == 3, ct);
        await PumpServerAsync(fixture, () => fixture.DisconnectErrors.Count == 2, ct);
        Assert.Equal(2, fixture.DisconnectErrors.Count);
        Assert.Empty(fixture.UnexpectedErrors);
    }

    private static NetworkSyncClient<int, int, int> NewClient(
        IZlinkStreamConnector connector,
        List<ReceivedObjects<int>> snapshots,
        ReconnectFixture fixture
    )
    {
        var client = new NetworkSyncClient<int, int, int>(() => fixture.ClientNow);
        client.Attach(connector, MatchSettings.MatchId);
        // A separate observer captures delivered snapshots; client handlers run on the same manual dispatch.
        connector.On(
            NetworkSyncPackets.Snapshot,
            (message, _) =>
            {
                snapshots.Add(ReceivedObjects<int>.Decode(message.Payload));
                return ValueTask.CompletedTask;
            }
        );
        return client;
    }

    private static IZlinkStreamConnector CreateConnector(Node node) =>
        ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri(node.Endpoint(ZLinkListenerKind.Stream, Stream)),
                DispatchMode = ZlinkStreamDispatchMode.Manual,
            }
        );

    private static async Task AdvanceToAsync(
        IZlinkStreamConnector connector,
        ReconnectFixture fixture,
        List<ReceivedObjects<int>> snapshots,
        TestClock clock,
        ulong target,
        CancellationToken ct
    )
    {
        var tickUs = 50_000UL;
        var nextTick = clock.Now / tickUs + 1;
        for (var tick = nextTick; tick <= target; tick++)
        {
            clock.Set(tick * tickUs);
            fixture.ClientNow = clock.Now + 2_000;
            await PumpDispatchUntilAsync(
                connector,
                fixture,
                () => snapshots.Count != 0 && snapshots[^1].Anchor.Tick >= tick,
                ct
            );
        }
    }

    private static bool HasDistinctSnapshots(List<ReceivedObjects<int>> snapshots, int start) =>
        snapshots.Skip(start).Select(snapshot => snapshot.Anchor.Tick).Distinct().Take(2).Count() == 2;

    private static async Task StartClientClockAsync(IZlinkStreamConnector connector,
        NetworkSyncClient<int, int, int> client, ReconnectFixture fixture, TestClock clock, CancellationToken ct)
    {
        fixture.ClientNow = clock.Now + 2_000;
        var pongSeen = false;
        using var probe = connector.On(NetworkSyncPackets.Pong, (_, _) =>
        {
            pongSeen = true;
            return ValueTask.CompletedTask;
        });
        var inputs = fixture.Packets.Count(packet => packet == NetworkSyncPackets.Input);
        Assert.False((await client.Advance(TimeSpan.Zero, 0, ct)).HasState);
        fixture.ClientNow += 2_000;
        await PumpDispatchUntilAsync(connector, fixture, () => pongSeen, ct);
        Assert.Equal(inputs, fixture.Packets.Count(packet => packet == NetworkSyncPackets.Input));
    }

    private static async Task PumpSimulationUntilAsync(
        IZlinkStreamConnector connector,
        ReconnectFixture fixture,
        List<ReceivedObjects<int>> snapshots,
        TestClock clock,
        Func<bool> complete,
        CancellationToken ct
    )
    {
        var until = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (!complete())
        {
            var targetTick = clock.Now / 50_000 + 1;
            clock.Set(targetTick * 50_000);
            fixture.ClientNow = clock.Now + 2_000;
            await connector.Dispatch.Async(ct);
            fixture.ClientNow += 2_000;
            if (fixture.Error is { } error)
                throw new InvalidOperationException(error);
            while (
                (snapshots.Count == 0 || snapshots[^1].Anchor.Tick < targetTick)
                && DateTime.UtcNow < until
            )
            {
                await connector.Dispatch.Async(ct);
                await Task.Delay(1, ct);
            }
            if (DateTime.UtcNow >= until)
                throw new TimeoutException(
                    $"Condition not reached; packets={string.Join(",", fixture.Packets)}, "
                        + $"snapshots={snapshots.Count}, actions={string.Join(",", snapshots.Select(s => s.LastActionId?.ToString() ?? "null"))}, "
                        + $"applied={string.Join(",", snapshots.Select(s => s.LastAppliedInputTick?.ToString() ?? "null"))}, "
                        + $"feedback={string.Join(",", snapshots.Select(s => s.InputFeedback?.T1Us.ToString() ?? "null"))}."
                );
        }
    }

    private static async Task PumpDispatchUntilAsync(
        IZlinkStreamConnector connector,
        ReconnectFixture fixture,
        Func<bool> complete,
        CancellationToken ct
    )
    {
        var until = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (!complete())
        {
            await connector.Dispatch.Async(ct);
            if (fixture.Error is { } error)
                throw new InvalidOperationException(error);
            if (DateTime.UtcNow >= until)
                throw new TimeoutException(
                    $"Condition not reached; joins={fixture.JoinCount}, "
                        + $"packets={string.Join(",", fixture.Packets)}, "
                        + $"error={fixture.Error ?? "none"}."
                );
            await Task.Delay(1, ct);
        }
    }

    private static async Task PumpServerAsync(
        ReconnectFixture fixture,
        Func<bool> complete,
        CancellationToken ct
    )
    {
        while (!complete())
        {
            if (fixture.Error is { } error)
                throw new InvalidOperationException(error);
            await Task.Delay(1, ct);
        }
    }

    private static async Task WaitForPeerAsync(Node node, CancellationToken ct)
    {
        var topology = node.Provider.GetRequiredService<IZLinkRouteMeshRuntime>();
        await foreach (var observation in topology.ObserveAsync(Mesh, ct))
            if (observation.Status.ReadyPeerCount == 1)
                return;
        throw new InvalidOperationException("RouteMesh stopped before the remote peer was ready.");
    }

    private static async Task<Node> StartAsync(
        string prefix,
        ReconnectFixture fixture,
        Action<IZLinkFrameworkOptions> configure,
        CancellationToken ct
    )
    {
        var services = new ServiceCollection();
        services.AddLogging(builder => builder.AddSimpleConsole());
        services.AddSingleton(fixture);
        services.AddSingleton(new MatchSettings(20, fixture.Clock));
        services.AddZLinkFramework(options =>
        {
            options.Codecs.Use(new NetworkSyncWireCodec());
            options.DisableImplicitHandlerAutoRegistration();
            options.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            options.AddLocationStore(
                new ZLinkRedisLocationStore(redis =>
                {
                    redis.ConnectionString =
                        Environment.GetEnvironmentVariable("ZLINK_REDIS_TEST_ENDPOINT")
                        ?? "127.0.0.1:6379";
                    redis.KeyPrefix = prefix;
                })
            );
            configure(options);
        });
        var provider = services.BuildServiceProvider();
        var node = new Node(
            provider,
            provider.GetServices<IHostedService>().ToArray(),
            provider.GetRequiredService<IZLinkFrameworkRuntime>()
        );
        try
        {
            foreach (var service in node.Hosted)
                await service.StartAsync(ct);
            await foreach (var observation in node.Runtime.ObserveAsync(ct))
                if (observation.Status.State == ZLinkFrameworkRuntimeState.Serving)
                    return node;
            throw new InvalidOperationException("Runtime stopped before serving.");
        }
        catch
        {
            await node.DisposeAsync();
            throw;
        }
    }

    private sealed record Node(
        ServiceProvider Provider,
        IHostedService[] Hosted,
        IZLinkFrameworkRuntime Runtime
    ) : IAsyncDisposable
    {
        public string Endpoint(ZLinkListenerKind kind, string name) =>
            Runtime.GetListenerStatus(kind, name).Endpoint!;

        public async ValueTask DisposeAsync()
        {
            foreach (var service in Hosted.Reverse())
                await service.StopAsync(CancellationToken.None);
            await Provider.DisposeAsync();
        }
    }

    public sealed class ReconnectFixture
    {
        public TestClock Clock { get; } = new();
        public ulong ClientNow { get; set; }
        public int JoinCount;
        public int BindCount;
        public int DisconnectCount;
        public string? Error;
        internal ConcurrentQueue<string> Packets { get; } = new();
        internal ConcurrentQueue<ZLinkStreamError> DisconnectErrors { get; } = new();
        internal ConcurrentQueue<ZLinkStreamError> UnexpectedErrors { get; } = new();
        public int Barriers;
        internal ConcurrentQueue<string> ConnectedSessions { get; } = new();
        internal ConcurrentQueue<IZLinkSessionContext> SessionContexts { get; } = new();
        internal ConcurrentQueue<string> DisconnectedSessions { get; } = new();
        internal string? FirstSessionId;
        internal IZLinkSessionContext? FirstSessionContext;
        internal Systems.Zlink.ActorRef? PlayerActor;
    }

    public sealed record ReconnectJoin;

    public sealed record ReconnectBarrier;

    public sealed record ReconnectDrop;

    public sealed class ReconnectPlayerFactory : IZLinkActorFactory<TestPlayer>
    {
        public ValueTask<TestPlayer> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct
        ) => ValueTask.FromResult(new TestPlayer(context));
    }

    public sealed class ReconnectEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<TestPlayer>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<ReconnectJoinHandler, TestPlayer>(
                nameof(ReconnectJoin)
            );

        public ValueTask OnJoinedActorAsync(TestPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(TestPlayer actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    public sealed class ReconnectJoinHandler
        : IZLinkEntrySpotActorSendHandler<ReconnectEntry, TestPlayer, ReconnectJoin>
    {
        public ValueTask HandleAsync(
            ReconnectEntry spot,
            TestPlayer actor,
            IZLinkMessageContext context,
            ReconnectJoin message,
            CancellationToken ct
        )
        {
            actor.Context.JoinSpot(MatchSettings.MatchId).Defer();
            return ValueTask.CompletedTask;
        }
    }

    public sealed class ReconnectSession(
        IZLinkSessionContext context,
        IZLinkActorManager actors,
        ReconnectFixture fixture
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public async ValueTask OnDispatchAsync(
            ZLinkSessionDispatchContext dispatch,
            ZLinkMessage payload,
            CancellationToken ct
        )
        {
            if (dispatch.PacketName == nameof(ReconnectJoin))
            {
                var firstBinding = fixture.PlayerActor is null;
                var created = await actors
                    .GetOrCreate(PlayerType, PlayerType)
                    .InMesh(Mesh)
                    .Request(ZLinkMessage.Empty)
                    .Async(ct);
                var actor = created switch
                {
                    ZLinkActorCreateResult.Created value => value.Actor,
                    ZLinkActorCreateResult.Existing value => value.Actor,
                    _ => throw new InvalidOperationException("Player actor resolution failed."),
                };
                if (fixture.PlayerActor is { } previousActor)
                {
                    Assert.Equal(previousActor.ActorId, actor.ActorId);
                    Assert.Equal(previousActor.ObjectGeneration, actor.ObjectGeneration);
                }
                fixture.PlayerActor = actor;
                var binding = await Context.Actors.BindAsync(actor, ct);
                Interlocked.Increment(ref fixture.BindCount);
                if (firstBinding)
                    await binding.RelayAsync(payload);
            }
            else if (dispatch.PacketName == nameof(ReconnectBarrier))
                await Context.Actors.Bound.Single().RelayAsync(payload);
            else if (dispatch.PacketName == nameof(ReconnectDrop))
                await Context.CloseAsync();
            else
                Assert.True(
                    await NetworkSyncSession.TryRelayAsync(
                        dispatch,
                        payload,
                        Context.Actors.Bound.Single()
                    ),
                    $"Packet {dispatch.PacketName} was not owned by network sync."
                );
            fixture.Packets.Enqueue(dispatch.PacketName);
        }

        public ValueTask OnConnectedAsync(CancellationToken ct)
        {
            fixture.ConnectedSessions.Enqueue(Context.SessionId);
            fixture.SessionContexts.Enqueue(Context);
            fixture.FirstSessionId ??= Context.SessionId;
            fixture.FirstSessionContext ??= Context;
            return ValueTask.CompletedTask;
        }

        public ValueTask OnDisconnectedAsync(CancellationToken ct)
        {
            fixture.DisconnectedSessions.Enqueue(Context.SessionId);
            return ValueTask.CompletedTask;
        }

        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct)
        {
            if (error.DisconnectReason is not null)
                fixture.DisconnectErrors.Enqueue(error);
            else
            {
                fixture.UnexpectedErrors.Enqueue(error);
                fixture.Error = error.Message;
            }
            return ValueTask.CompletedTask;
        }
    }

    public sealed class ReconnectMatch(
        IZLinkSpotContext context,
        MatchSettings settings,
        ReconnectFixture fixture,
        ILogger<ReconnectMatch> logger
    )
        : NetworkSyncSpot<ReconnectMatch, TestPlayer, int, int, int>(
            context,
            logger,
            static actor => actor.Context.BoundSession,
            settings.Clock
        )
    {
        private int _state;

        protected override NetworkSyncOptions Options => new() { TickRate = 20, SnapshotRate = 20 };

        protected override void Configure()
        {
            Context.Handlers.AddActorPacket<ReconnectBarrierHandler, TestPlayer>(
                nameof(ReconnectBarrier)
            );
        }

        protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        protected override ValueTask OnJoinedActorAsync(TestPlayer actor, CancellationToken ct)
        {
            Interlocked.Increment(ref fixture.JoinCount);
            return ValueTask.CompletedTask;
        }

        protected override ValueTask OnDisconnectActorAsync(
            TestPlayer actor,
            CancellationToken ct
        )
        {
            Interlocked.Increment(ref fixture.DisconnectCount);
            return ValueTask.CompletedTask;
        }

        public override int MissingInput(string actorId) => 0;

        public override void Step(in NetworkSyncStep<int, int> step)
        {
            for (var i = 0; i < step.Players.Length; i++)
            {
                var player = step.Players[i];
                _state += player.Input;
            }
        }

        public override void CaptureObjects(NetworkSyncObjectWriter<int> writer) => writer.Put(new(0), _state);
    }

    public sealed class ReconnectBarrierHandler(ReconnectFixture fixture)
        : IZLinkSpotActorSendHandler<ReconnectMatch, TestPlayer, ReconnectBarrier>
    {
        public ValueTask HandleAsync(
            ReconnectMatch spot,
            TestPlayer actor,
            IZLinkMessageContext context,
            ReconnectBarrier message,
            CancellationToken ct
        )
        {
            Interlocked.Increment(ref fixture.Barriers);
            return ValueTask.CompletedTask;
        }
    }

}
