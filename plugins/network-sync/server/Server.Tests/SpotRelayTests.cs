using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json.Serialization;
using System.Threading.Channels;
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
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class SpotRelayTests
{
    private const string Mesh = "network-sync";
    private const string Stream = "players";
    private const string Match = "match";
    private const string Actor = "player";
    private const string PlayerType = "player";
    private const string MatchType = "network-sync-match";

    [Theory]
    [InlineData(false, NetworkSyncRewindFailurePolicy.Current, NetworkSyncActionValidationStatus.Accepted)]
    [InlineData(false, NetworkSyncRewindFailurePolicy.Reject, NetworkSyncActionValidationStatus.Rejected)]
    [InlineData(true, NetworkSyncRewindFailurePolicy.Current, NetworkSyncActionValidationStatus.Current)]
    public async Task RelayedInputAndSnapshotAdmission(bool delayAdmission, NetworkSyncRewindFailurePolicy policy,
        NetworkSyncActionValidationStatus expectedValidation)
    {
        var fixture = new MatchFixture(delayAdmission, policy,
            everyTickSnapshots: !delayAdmission && expectedValidation == NetworkSyncActionValidationStatus.Accepted);
        using var traces = CaptureFlow();
        await RunRelayAsync(fixture, (client, snapshots, pongs, ct) => delayAdmission
            ? CheckDelayedAdmissionAsync(client, snapshots, fixture, ct)
            : CheckLateInputAsync(client, snapshots, pongs, fixture, expectedValidation, ct));
        // Every Room records rewind history each tick, even while snapshot admission is held.
        if (delayAdmission)
            Assert.True(fixture.CaptureCount >= 8, $"CaptureRewind ran {fixture.CaptureCount} times.");
    }

    [Fact]
    public async Task InputWithActionsIsDroppedAsDecodeError()
    {
        var fixture = new MatchFixture(delayAdmission: false);
        var decodeErrors = new ConcurrentQueue<string?>();
        using var traces = CaptureFlow(activity =>
        {
            if (activity.OperationName == "zlink.dispatch_error"
                && Equals(activity.GetTagItem("packet_name"), nameof(NetworkSyncInputV1)))
                decodeErrors.Enqueue(activity.GetTagItem("reason") as string);
        });

        await RunRelayAsync(fixture, async (client, snapshots, _, ct) =>
        {
            await client.Send(new NetworkSyncInputV1(Match, 1, 1, 123, null, 7, [new(1, 5)])).Async(ct);
            await client.Send(new InputBarrier()).Async(ct);
            await fixture.Barriers.Reader.ReadAsync(ct);
            fixture.Clock.Advance(TimeSpan.FromMilliseconds(100));

            var snapshot = await snapshots.ReadAsync(ct);
            Assert.True(snapshot.Anchor.Tick >= 1);
            Assert.Equal(0, snapshot.State);
            Assert.Null(snapshot.LastActionId);
            Assert.Null(snapshot.LastAppliedInputTick);
            Assert.Null(snapshot.InputFeedback);
            Assert.Empty(fixture.ActionValidations);
            Assert.Equal("decode_error", Assert.Single(decodeErrors));
        });
    }

    private static async Task RunRelayAsync(MatchFixture fixture,
        Func<IZlinkStreamConnector, ChannelReader<NetworkSyncSnapshotV1>,
            ChannelReader<NetworkSyncPongV1>, CancellationToken, Task> check)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = deadline.Token;
        var prefix = $"network-sync:{Guid.NewGuid():N}:";
        await using var match = await StartAsync(prefix, fixture, options =>
            options.AddRouteMesh(Mesh).SetRoutingIdPrefix("match").Listen("tcp://127.0.0.1:0")
                .Objects().Server().AddEntrySpot<Entry>()
                .AddActorFactory<Player, PlayerFactory>(PlayerType, f => f.DisableRelocation())
                .AddSpotFactory<Room>(MatchType, f =>
                    f.ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide).DisableRelocation()), ct);
        var spot = await match.Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(Match, MatchType).InMesh(Mesh).Async(ct);
        Assert.NotEqual(ZLinkSpotCreateState.Rejected, spot.State);

        await using var session = await StartAsync(prefix, fixture, options =>
        {
            options.AddRouteMesh(Mesh).SetRoutingIdPrefix("session").Listen("tcp://127.0.0.1:0")
                .Objects().Client();
            options.AddStreamNode(Stream).Bind("tcp://127.0.0.1:0")
                .EnableActorDispatch().AddSession<PlayerSession>();
        }, ct);
        Assert.NotEqual(match.Endpoint(ZLinkListenerKind.RouteMesh, Mesh),
            session.Endpoint(ZLinkListenerKind.RouteMesh, Mesh));

        var client = ZlinkStreamConnectorFactory.Create(new ZlinkStreamConnectorOptions
        {
            Endpoint = new Uri(session.Endpoint(ZLinkListenerKind.Stream, Stream)),
            DispatchMode = ZlinkStreamDispatchMode.Immediate,
        });
        var pongs = Channel.CreateUnbounded<NetworkSyncPongV1>();
        client.On<NetworkSyncPongV1>((message, _) =>
        {
            pongs.Writer.TryWrite(message.Payload);
            return ValueTask.CompletedTask;
        });
        var snapshots = Channel.CreateUnbounded<NetworkSyncSnapshotV1>();
        client.On<NetworkSyncSnapshotV1>((message, _) =>
        {
            snapshots.Writer.TryWrite(message.Payload);
            return ValueTask.CompletedTask;
        });

        try
        {
            await client.Connect.Async(ct);
            await client.Send(new JoinMatch()).Async(ct);
            await fixture.Joined.Task.WaitAsync(ct);
            await check(client, snapshots.Reader, pongs.Reader, ct);
        }
        finally
        {
            fixture.ReleaseAdmission.TrySetResult();
            fixture.ReleaseTurn.TrySetResult();
            await client.DisposeAsync();
        }

        await fixture.Disconnected.Task.WaitAsync(ct);
        Assert.Equal(1, fixture.DisconnectCount);
    }

    private static async Task CheckLateInputAsync(
        IZlinkStreamConnector client, ChannelReader<NetworkSyncSnapshotV1> snapshots,
        ChannelReader<NetworkSyncPongV1> pongs, MatchFixture fixture,
        NetworkSyncActionValidationStatus expectedValidation, CancellationToken ct)
    {
        await client.Send(new NetworkSyncPingV1(Match, 42, 12)).Async(ct);
        var pong = await pongs.ReadAsync(ct);
        Assert.Equal(42UL, pong.ProbeId);
        Assert.Equal(12UL, pong.T1Us);
        Assert.Equal(1UL, pong.Anchor.Epoch);
        Assert.Equal(0UL, pong.Anchor.Tick);
        Assert.Equal(33_334UL, pong.Anchor.TickUs);
        Assert.Equal(0UL, pong.HoldUs);

        await client.Send(new InputBarrier(true)).Async(ct);
        await fixture.TurnHeld.Task.WaitAsync(ct);
        await client.Send(new NetworkSyncInputV1(Match, 1, 1, 123, null, 0, [])).Async(ct);
        await fixture.InputAtSession.Task.WaitAsync(ct);
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(100));
        fixture.ReleaseTurn.SetResult();
        await client.Send(new InputBarrier()).Async(ct);
        await fixture.Barriers.Reader.ReadAsync(ct);
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(100));

        // Wait for the snapshot that carries this input's feedback. Wakeup timing decides
        // which ticks get a snapshot (a late wakeup runs up to four ticks), so no tick is fixed.
        NetworkSyncSnapshotV1 snapshot;
        var receivedSnapshotTicks = new List<ulong>();
        do
        {
            snapshot = await snapshots.ReadAsync(ct);
            receivedSnapshotTicks.Add(snapshot.Anchor.Tick);
        } while (snapshot.InputFeedback?.T1Us != 123 && snapshot.Anchor.Tick < 6);

        var feedback = Assert.IsType<Feedback>(snapshot.InputFeedback);
        Assert.Equal("Late", feedback.Disposition);
        Assert.Equal(-66_667, feedback.ArrivalMarginUs);
        Assert.InRange(feedback.HoldUs, 0UL, 100_000UL);
        Assert.Equal(1UL, feedback.TargetTick);
        Assert.Equal(Match, snapshot.Anchor.MatchId);
        Assert.Null(snapshot.LastAppliedInputTick);
        Assert.Null(snapshot.LastActionId);
        Assert.True(snapshot.UsedFallbackInput);

        var validView = expectedValidation == NetworkSyncActionValidationStatus.Accepted;
        if (validView)
        {
            var previousTick = snapshot.Anchor.Tick;
            fixture.Clock.Advance(TimeSpan.FromMilliseconds(100));
            do
            {
                snapshot = await snapshots.ReadAsync(ct);
                receivedSnapshotTicks.Add(snapshot.Anchor.Tick);
            } while (snapshot.Anchor.Tick < previousTick + 3);
        }
        var priorSnapshotTicks = receivedSnapshotTicks.Where(tick => tick < snapshot.Anchor.Tick)
            .Distinct().TakeLast(2).ToArray();
        var fromTick = validView ? priorSnapshotTicks[0] : 1;
        var toTick = validView ? priorSnapshotTicks[1] : 2;
        var actionTargetTick = validView ? snapshot.Anchor.Tick + 1 : 8;
        var fractionQ16 = validView ? ushort.MaxValue : (ushort)32768;
        await client.Send(new NetworkSyncInputV1(Match, 1, actionTargetTick, 456, snapshot.Anchor.Tick, 7,
            [])).Async(ct);
        await client.Send(new NetworkSyncActionsV1(Match, 1, actionTargetTick,
            [new TestAction(0, 1, new TestView(fromTick, toTick, fractionQ16)),
             new TestAction(1, 2, new TestView(fromTick, toTick, fractionQ16)),
             new TestAction(2, 2, new TestView(fromTick, toTick, fractionQ16))])).Async(ct);
        await client.Send(new InputBarrier()).Async(ct);
        await fixture.Barriers.Reader.ReadAsync(ct);
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(100));

        // The feedback rides the next flushed snapshot, which may come before tick 8 applies.
        Feedback? accepted = null;
        do
        {
            snapshot = await snapshots.ReadAsync(ct);
            if (snapshot.InputFeedback?.T1Us == 456)
                accepted = snapshot.InputFeedback;
        } while (accepted is null || snapshot.Anchor.Tick < actionTargetTick);
        Assert.NotNull(accepted);
        Assert.Equal("Accepted", accepted.Disposition);
        Assert.Equal(456UL, accepted.T1Us);
        Assert.Equal(validView ? 33_334 : 66_667, accepted.ArrivalMarginUs);
        Assert.Equal(actionTargetTick, snapshot.LastAppliedInputTick);
        Assert.Equal(2UL, snapshot.LastActionId);
        Assert.True(fixture.ActionValidations.Any(result => result?.Status == expectedValidation),
            $"Expected {expectedValidation} for view {fromTick}->{toTick} at snapshot {snapshot.Anchor.Tick}; observed {string.Join(", ", fixture.ActionValidations.Select(result => result?.Status))}.");
        if (validView)
        {
            Assert.True(fixture.RewindFrames.TryPeek(out var frame));
            Assert.Equal((long)fromTick, frame.FromTick);
            Assert.Equal((long)toTick, frame.ToTick);
            Assert.Equal(0.9999847412109375, frame.Fraction);
            Assert.True(fixture.CaptureCount > 0);
        }
        // The selected tick applies input 7 and action 5; later ticks reuse the held input 7.
        Assert.InRange(snapshot.Anchor.Tick, actionTargetTick, actionTargetTick + 5);
        Assert.Equal(12 + 7 * (int)(snapshot.Anchor.Tick - actionTargetTick), snapshot.State);
    }

    private static async Task CheckDelayedAdmissionAsync(
        IZlinkStreamConnector client, ChannelReader<NetworkSyncSnapshotV1> snapshots,
        MatchFixture fixture, CancellationToken ct)
    {
        fixture.Clock.Advance(TimeSpan.FromMilliseconds(100));
        var first = await snapshots.ReadAsync(ct);
        Assert.Equal(3UL, first.Anchor.Tick);

        foreach (var expectedTick in new long[] { 6, 9 })
        {
            fixture.Clock.Advance(TimeSpan.FromMilliseconds(100));
            long tick;
            do
            {
                tick = await fixture.Steps.Reader.ReadAsync(ct);
            } while (tick < expectedTick);
            Assert.Equal(expectedTick, tick);
            await client.Send(new InputBarrier()).Async(ct);
            await fixture.Barriers.Reader.ReadAsync(ct);
            Assert.Equal(new[] { 3UL }, fixture.Submissions.ToArray());
        }

        fixture.ReleaseAdmission.SetResult();
        var next = await snapshots.ReadAsync(ct);
        Assert.Equal(9UL, next.Anchor.Tick);
        Assert.Equal(new[] { 3UL, 9UL }, fixture.Submissions.ToArray());
    }

    private static async Task<Node> StartAsync(
        string prefix, MatchFixture fixture, Action<IZLinkFrameworkOptions> configure, CancellationToken ct)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(fixture);
        services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            options.AddLocationStore(new ZLinkRedisLocationStore(redis =>
            {
                redis.ConnectionString = Environment.GetEnvironmentVariable("ZLINK_REDIS_TEST_ENDPOINT") ?? "127.0.0.1:6379";
                redis.KeyPrefix = prefix;
            }));
            configure(options);
        });
        var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();
        var runtime = provider.GetRequiredService<IZLinkFrameworkRuntime>();
        var node = new Node(provider, hosted, runtime);
        try
        {
            foreach (var service in hosted)
                await service.StartAsync(ct);
            await foreach (var observation in runtime.ObserveAsync(ct))
            {
                if (observation.Status.State == ZLinkFrameworkRuntimeState.Serving)
                    return node;
                if (observation.Status.State != ZLinkFrameworkRuntimeState.Preparing)
                    throw new InvalidOperationException($"Unexpected startup state {observation.Status.State}.");
            }
            throw new InvalidOperationException("Runtime stopped before serving.");
        }
        catch
        {
            await node.DisposeAsync();
            throw;
        }
    }

    private sealed record Node(ServiceProvider Provider, IHostedService[] Hosted, IZLinkFrameworkRuntime Runtime)
        : IAsyncDisposable
    {
        public string Endpoint(ZLinkListenerKind kind, string name) => Runtime.GetListenerStatus(kind, name).Endpoint!;

        public async ValueTask DisposeAsync()
        {
            try
            {
                foreach (var service in Hosted.Reverse())
                    await service.StopAsync(CancellationToken.None);
            }
            finally
            {
                await Provider.DisposeAsync();
            }
        }
    }

    private static ActivityListener? CaptureFlow(Action<Activity>? observe = null)
    {
        var path = Environment.GetEnvironmentVariable("NETWORK_SYNC_FLOW_LOG");
        if (path is null && observe is null)
            return null;

        var gate = new object();
        var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Zlink.Framework",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                observe?.Invoke(activity);
                if (path is null)
                    return;
                lock (gate)
                    File.AppendAllText(path, $"{activity.OperationName} {System.Text.Json.JsonSerializer.Serialize(activity.TagObjects)}{Environment.NewLine}");
            },
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    public sealed class MatchFixture(bool delayAdmission, NetworkSyncRewindFailurePolicy rewindFailurePolicy = NetworkSyncRewindFailurePolicy.Current,
        bool everyTickSnapshots = false)
    {
        public bool DelayAdmission { get; } = delayAdmission;
        public NetworkSyncRewindFailurePolicy RewindFailure { get; } = rewindFailurePolicy;
        public bool EveryTickSnapshots { get; } = everyTickSnapshots;
        public ManualClock Clock { get; } = new();
        public TaskCompletionSource Joined { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Disconnected { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int DisconnectCount;
        public TaskCompletionSource ReleaseAdmission { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource TurnHeld { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseTurn { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource InputAtSession { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Channel<long> Steps { get; } = Channel.CreateUnbounded<long>();
        public Channel<bool> Barriers { get; } = Channel.CreateUnbounded<bool>();
        public ConcurrentQueue<ulong> Submissions { get; } = new();
        public ConcurrentQueue<NetworkSyncActionValidation?> ActionValidations { get; } = new();
        public ConcurrentQueue<NetworkSyncRewindFrame<int>> RewindFrames { get; } = new();
        public int CaptureCount;
    }

    public sealed class ManualClock : TimeProvider
    {
        private long _timestamp;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => Interlocked.Read(ref _timestamp);
        public void Advance(TimeSpan duration) => Interlocked.Add(ref _timestamp, duration.Ticks);
    }

    public sealed class Player(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
    }

    public sealed class PlayerFactory : IZLinkActorFactory<Player>
    {
        public ValueTask<Player> CreateAsync(IZLinkActorContext context, CancellationToken ct) =>
            ValueTask.FromResult(new Player(context));
    }

    private sealed class HoldingSession(IZLinkBoundSession session, MatchFixture fixture) : IZLinkBoundSession
    {
        private bool _heldFirst;

        public IZLinkBoundSessionSendCall Send<TMessage>(TMessage message)
        {
            var call = session.Send(message);
            if (message is not global::Zlink.NetworkSync.Server.NetworkSyncSnapshotV1<int> snapshot)
                return call;

            fixture.Submissions.Enqueue(snapshot.Anchor.Tick);
            if (_heldFirst)
                return call;

            _heldFirst = true;
            return new HoldingCall(call, fixture.ReleaseAdmission.Task);
        }

        public ValueTask DisconnectAsync(CancellationToken ct = default) => session.DisconnectAsync(ct);
    }

    private sealed class HoldingCall(IZLinkBoundSessionSendCall call, Task hold) : IZLinkBoundSessionSendCall
    {
        public IZLinkBoundSessionSendCall Unreliable(byte channel)
        {
            call.Unreliable(channel);
            return this;
        }

        public IZLinkBoundSessionSendCall Metadata(string key, string value)
        {
            call.Metadata(key, value);
            return this;
        }

        public IZLinkBoundSessionSendCall Metadata(ZLinkMessageMetadata metadata)
        {
            call.Metadata(metadata);
            return this;
        }

        public async ValueTask Async()
        {
            await call.Async();
            await hold;
        }
    }

    public sealed class Entry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<Player>
    {
        public IZLinkEntrySpotContext Context { get; } = context;
        public void Configure() => Context.Handlers.AddActorPacket<JoinHandler, Player>(nameof(JoinMatch));
        public ValueTask OnJoinedActorAsync(Player actor, CancellationToken ct) => ValueTask.CompletedTask;
        public ValueTask OnLeaveActorAsync(Player actor, CancellationToken ct) => ValueTask.CompletedTask;
    }

    public sealed class JoinHandler : IZLinkEntrySpotActorSendHandler<Entry, Player, JoinMatch>
    {
        public ValueTask HandleAsync(Entry spot, Player actor, IZLinkMessageContext context, JoinMatch message, CancellationToken ct)
        {
            actor.Context.JoinSpot(Match).Defer();
            return ValueTask.CompletedTask;
        }
    }

    public sealed class PlayerSession(IZLinkSessionContext context, IZLinkActorManager actors, MatchFixture fixture) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public async ValueTask OnDispatchAsync(ZLinkSessionDispatchContext dispatch, ZLinkMessage payload, CancellationToken ct)
        {
            if (dispatch.PacketName == nameof(JoinMatch))
            {
                var created = await actors.GetOrCreate(Actor, PlayerType).InMesh(Mesh)
                    .Request(ZLinkMessage.Empty).Async(ct);
                var actor = Assert.IsType<ZLinkActorCreateResult.Created>(created).Actor;
                var binding = await Context.Actors.BindAsync(actor, ct);
                await binding.RelayAsync(payload);
            }
            else if (dispatch.PacketName == nameof(InputBarrier))
            {
                await Context.Actors.Bound.Single().RelayAsync(payload);
            }
            else
            {
                await NetworkSyncSession.TryRelayAsync(dispatch, payload, Context.Actors.Bound.SingleOrDefault());
                if (dispatch.PacketName == nameof(NetworkSyncInputV1))
                    fixture.InputAtSession.TrySetResult();
            }
        }

        public ValueTask OnConnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;
        public ValueTask OnDisconnectedAsync(CancellationToken ct) => ValueTask.CompletedTask;
        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken ct) =>
            ValueTask.FromException(new InvalidOperationException(error.Message));
    }

    public sealed class Room(IZLinkSpotContext context, MatchFixture fixture, ILogger<Room> logger)
        : NetworkSyncSpot<Room, Player, int, int, int>(context, logger,
            actor => fixture.DelayAdmission ? new HoldingSession(actor.Context.BoundSession, fixture) : actor.Context.BoundSession,
            fixture.Clock), INetworkSyncRewindable<int>
    {
        private int _state;
        private MatchFixture Fixture { get; } = fixture;

        protected override NetworkSyncOptions Options => new()
        {
            RewindFailure = Fixture.RewindFailure,
            SnapshotRate = Fixture.EveryTickSnapshots ? 30 : 20,
        };

        protected override void Configure() =>
            Context.Handlers.AddActorPacket<BarrierHandler, Player>(nameof(InputBarrier));

        internal override TimeSpan? MaxInterpolationDelay =>
            Fixture.EveryTickSnapshots ? TimeSpan.FromMilliseconds(200) : null;

        protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId, ZLinkMessage request, CancellationToken ct) =>
            ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        protected override ValueTask OnJoinedActorAsync(Player actor, CancellationToken ct)
        {
            Fixture.Joined.TrySetResult();
            return ValueTask.CompletedTask;
        }

        protected override ValueTask OnDisconnectActorAsync(Player actor, CancellationToken ct)
        {
            Interlocked.Increment(ref Fixture.DisconnectCount);
            Fixture.Disconnected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public int CaptureRewind()
        {
            Interlocked.Increment(ref Fixture.CaptureCount);
            return _state;
        }

        public override void Step(in NetworkSyncStep<int, int> step)
        {
            for (var index = 0; index < step.Players.Length; index++)
            {
                var input = step.Players[index];
                Assert.Equal(Actor, input.ActorId);
                _state += input.Input;
                for (var action = 0; action < input.Actions.Length; action++)
                {
                    var appliedAction = input.Actions[action];
                    _state += appliedAction.Payload;
                    Fixture.ActionValidations.Enqueue(appliedAction.Validation);
                    if (appliedAction.TryGetRewound<int>(out var frame))
                        Fixture.RewindFrames.Enqueue(frame);
                }
            }
            Fixture.Steps.Writer.TryWrite(step.Tick);
        }

        public override int Capture() => _state;

        public sealed class BarrierHandler : IZLinkSpotActorSendHandler<Room, Player, InputBarrier>
        {
            public async ValueTask HandleAsync(Room spot, Player actor, IZLinkMessageContext context,
                InputBarrier message, CancellationToken ct)
            {
                if (message.Hold)
                {
                    spot.Fixture.TurnHeld.TrySetResult();
                    await spot.Fixture.ReleaseTurn.Task.WaitAsync(ct);
                }
                else
                {
                    spot.Fixture.Barriers.Writer.TryWrite(true);
                }
            }
        }
    }

    public sealed record JoinMatch;
    public sealed record InputBarrier(bool Hold = false);
    public sealed record TestAction(
        [property: JsonPropertyName("action_id")] ulong Id,
        int Payload,
        [property: JsonPropertyName("view")] TestView? View = null);
    public sealed record TestView(
        [property: JsonPropertyName("from_tick")] ulong FromTick,
        [property: JsonPropertyName("to_tick")] ulong ToTick,
        [property: JsonPropertyName("fraction_q16"), JsonNumberHandling(JsonNumberHandling.AllowReadingFromString | JsonNumberHandling.WriteAsString)] ushort FractionQ16);
    public sealed record NetworkSyncInputV1(
        [property: JsonPropertyName("match_id")] string MatchId,
        ulong Epoch,
        [property: JsonPropertyName("target_tick")] ulong TargetTick,
        [property: JsonPropertyName("t1_us")] ulong T1Us,
        [property: JsonPropertyName("last_snapshot_tick")] ulong? LastSnapshotTick,
        int Input,
        TestAction[] Actions);

    public sealed record NetworkSyncActionsV1(
        [property: JsonPropertyName("match_id")] string MatchId,
        ulong Epoch,
        [property: JsonPropertyName("target_tick")] ulong TargetTick,
        TestAction[] Actions);

    public sealed record NetworkSyncSnapshotV1(
        Anchor Anchor, int State,
        [property: JsonPropertyName("last_action_id")] ulong? LastActionId,
        [property: JsonPropertyName("last_applied_input_tick")] ulong? LastAppliedInputTick,
        [property: JsonPropertyName("used_fallback_input")] bool UsedFallbackInput,
        [property: JsonPropertyName("input_feedback")] Feedback? InputFeedback);

    public sealed record Anchor(
        [property: JsonPropertyName("match_id")] string MatchId,
        ulong Epoch, ulong Tick,
        [property: JsonPropertyName("tick_us")] ulong TickUs,
        [property: JsonPropertyName("since_tick_us")] ulong SinceTickUs);

    public sealed record Feedback(
        [property: JsonPropertyName("target_tick")] ulong TargetTick,
        [property: JsonPropertyName("t1_us")] ulong T1Us,
        [property: JsonPropertyName("hold_us")] ulong HoldUs,
        [property: JsonPropertyName("arrival_margin_us")] long ArrivalMarginUs,
        string Disposition);
}
