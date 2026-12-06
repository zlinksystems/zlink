using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server.Tests;

/// <summary>Drives the Spot with fake Framework parts (11 spec section 11, 12 spec section 8, 13 spec section 6).</summary>
public sealed class NetworkSyncSpotTests
{
    private static readonly TimeSpan TickLength = TimeSpan.FromTicks(333_334);

    // ---- options (11 section 3, section 11 "서버 옵션") ----

    [Fact]
    public void OptionsDefaultsAreThirtyTwentyHundredFiftyDropCurrentJson()
    {
        var options = new NetworkSyncOptions();
        Assert.Equal(30, options.TickRate);
        Assert.Equal(20, options.SnapshotRate);
        Assert.Equal(TimeSpan.FromMilliseconds(150), options.InputHold);
        Assert.Equal(NetworkSyncLateActionPolicy.Drop, options.LateAction);
        Assert.Equal(NetworkSyncRewindFailurePolicy.Current, options.RewindFailure);
        Assert.Equal("application/json", options.Codec);
        Start(new GameSpot()); // the defaults pass configuration
    }

    [Fact]
    public void TickRateZeroFailsConfiguration() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => Start(new GameSpot { Opts = new() { TickRate = 0 } }));

    [Fact]
    public void SnapshotRateAboveTickRateFailsConfiguration() =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Start(new GameSpot { Opts = new() { TickRate = 10, SnapshotRate = 11 } }));

    [Fact]
    public void NegativeInputHoldFailsConfiguration() =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Start(new GameSpot { Opts = new() { InputHold = TimeSpan.FromMilliseconds(-1) } }));

    [Fact]
    public void UndefinedEnumValuesFailConfiguration()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Start(new GameSpot { Opts = new() { LateAction = (NetworkSyncLateActionPolicy)9 } }));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            Start(new GameSpot { Opts = new() { RewindFailure = (NetworkSyncRewindFailurePolicy)9 } }));
    }

    [Fact]
    public void NullOptionsFailConfiguration() =>
        Assert.Throws<ArgumentNullException>(() => Start(new GameSpot { Opts = null! }));

    [Fact]
    public void UnregisteredCodecIsAnArgumentException() =>
        Assert.Throws<ArgumentException>(() => Start(new GameSpot { Opts = new() { Codec = "text/plain" } }));

    [Theory]
    [InlineData("application/x-protobuf")]
    [InlineData("application/x-msgpack")]
    public void FrameworkCodecsOtherThanJsonAreNotSupportedYet(string codec) =>
        Assert.Throws<NotSupportedException>(() => Start(new GameSpot { Opts = new() { Codec = codec } }));

    [Fact]
    public async Task OptionsAreReadOnceDuringConfiguration()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Tick(5);
        Assert.Equal(1, spot.OptionsReads);
    }

    [Theory]
    [InlineData(150, 30, 5)]
    [InlineData(150, 60, 9)]
    [InlineData(0, 30, 0)]
    [InlineData(34, 30, 2)]
    public void InputHoldIsRoundedUpToTicks(int milliseconds, int tickRate, int expected) =>
        Assert.Equal(expected, NetworkSyncOptions.HeldTicks(TimeSpan.FromMilliseconds(milliseconds), tickRate));

    [Fact]
    public async Task InputHoldOptionSetsTheHeldTickCount()
    {
        var spot = new GameSpot { Opts = new() { TickRate = 60, SnapshotRate = 20, InputHold = TimeSpan.FromMilliseconds(150) } };
        var run = Start(spot);
        await run.Join("a");
        run.Input("a", targetTick: 1, input: 7);
        run.Tick(20);
        var sources = spot.Steps.Select(step => step.Players[0].Source).ToArray();
        Assert.Equal(NetworkSyncInputSource.Received, sources[0]);
        Assert.Equal(9, sources.Count(source => source == NetworkSyncInputSource.Held));
        Assert.All(sources.Skip(10), source => Assert.Equal(NetworkSyncInputSource.Missing, source));
    }

    // ---- Step view (11 section 4.1, section 11 "서버 callback") ----

    [Fact]
    public async Task StepCarriesReceivedHeldAndMissingSourcesWithDeltaTime()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Input("a", targetTick: 1, input: 7);
        run.Tick(8);

        var players = spot.Steps.Select(step => step.Players[0]).ToArray();
        Assert.Equal((NetworkSyncInputSource.Received, 7), (players[0].Source, players[0].Input));
        for (var i = 1; i <= 5; i++)
            Assert.Equal((NetworkSyncInputSource.Held, 7), (players[i].Source, players[i].Input));
        Assert.Equal(NetworkSyncInputSource.Missing, players[6].Source);
        Assert.Equal(0, players[6].Input); // MissingInput is not implemented: default(TInput)
        Assert.All(spot.Steps, step => Assert.Equal(TimeSpan.FromTicks(TimeSpan.TicksPerSecond / 30), step.DeltaTime));
    }

    [Fact]
    public async Task StepEpochAndLastAppliedInputTickMatchTheServer()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Tick(1);
        Assert.Null(spot.Steps[0].Players[0].LastAppliedInputTick);
        run.Input("a", targetTick: 2, input: 1);
        run.Tick(2);
        Assert.Equal(1L, spot.Steps[1].Epoch);
        Assert.Equal(2L, spot.Steps[1].Tick);
        Assert.Equal(2L, spot.Steps[1].Players[0].LastAppliedInputTick);
    }

    [Fact]
    public async Task OverriddenMissingInputIsUsedAfterTheHold()
    {
        var spot = new MissingSpot { Opts = new() { InputHold = TimeSpan.Zero } };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(2);
        Assert.All(spot.Steps, step => Assert.Equal((NetworkSyncInputSource.Missing, 99),
            (step.Players[0].Source, step.Players[0].Input)));
    }

    [Fact]
    public async Task LegacyGetMissingInputStillSuppliesTheMissingValue()
    {
        var spot = new LegacyGameSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Tick(1);
        Assert.Equal(42, spot.Steps[0].Players[0].Input);
    }

    // ---- rewind (11 section 4.2) ----

    [Fact]
    public async Task TryGetRewoundIsFalseWithoutRewindableOrWithoutView()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Input("a", 1, 1, actions: [new(5, 6, null)]);
        run.Tick(1);
        var action = spot.Steps[0].Players[0].Actions[0];
        Assert.Equal(5UL, action.Id);
        Assert.Null(action.Validation);
        Assert.False(action.RewoundOk);
    }

    [Fact]
    public async Task TryGetRewoundDistinguishesRejectedAndCurrentThroughValidation()
    {
        foreach (var policy in new[] { NetworkSyncRewindFailurePolicy.Reject, NetworkSyncRewindFailurePolicy.Current })
        {
            var spot = new RewindSpot { Opts = new() { RewindFailure = policy } };
            var run = Start(spot);
            await run.Join("a");
            run.Tick(2);
            // No acknowledged snapshots yet, so the claimed view time fails validation.
            run.Input("a", 3, 1, actions: [new(1, 1, new ViewV1 { FromTick = 1, ToTick = 2, FractionQ16 = 100 })]);
            run.Tick(2);
            var action = spot.Steps.SelectMany(step => step.Players).SelectMany(p => p.ActionsCopy).Single();
            var expected = policy == NetworkSyncRewindFailurePolicy.Reject
                ? NetworkSyncActionValidationStatus.Rejected
                : NetworkSyncActionValidationStatus.Current;
            Assert.Equal(expected, action.Validation!.Value.Status);
            Assert.False(action.RewoundOk);
        }
    }

    [Fact]
    public async Task RewindableCapturesEveryTickAndMismatchedTypeThrows()
    {
        var spot = new RewindSpot();
        var run = Start(spot);
        await run.Join("a");
        run.Input("a", 1, 1, actions: [new(1, 1, null)]);
        run.Tick(3);
        Assert.Equal(3, spot.RewindCaptures);
        Assert.Throws<InvalidOperationException>(() => spot.TryMismatchedType());
    }

    // ---- lifecycle (11 section 2.1, section 11) ----

    [Fact]
    public async Task BaseClassForwardsEveryLifecycleCallbackAfterItsOwnWork()
    {
        var spot = new GameSpot();
        var run = Start(spot);
        await run.Join("a");
        await run.Lifecycle.OnDisconnectActorAsync(run.Actor("a"), default);
        await run.Lifecycle.OnLeaveActorAsync(run.Actor("a"), default);
        await ((IZLinkSpot)spot).OnClosingAsync(default!, default);
        Assert.Equal(["Configure", "Initialize", "Joined:a", "Disconnect:a", "Leave:a", "Closing"],
            spot.Calls);
        await ((IZLinkUserSpotActorLifecycle<IZLinkActor>)spot).OnActorJoinAsync("a", default!, default);
        Assert.Equal("Join:a", spot.Calls[^1]);
    }

    [Fact]
    public async Task OldNamesStillWorkWhenOnlyTheyAreOverridden()
    {
        var spot = new LegacyGameSpot();
        var run = Start(spot);
        await run.Join("a");
        await run.Lifecycle.OnDisconnectActorAsync(run.Actor("a"), default);
        await run.Lifecycle.OnLeaveActorAsync(run.Actor("a"), default);
        await ((IZLinkSpot)spot).OnClosingAsync(default!, default);
        await ((IZLinkUserSpotActorLifecycle<IZLinkActor>)spot).OnActorJoinAsync("a", default!, default);
        Assert.Equal(["ConfigureMatch", "OnMatchInitialize", "OnPlayerJoined:a", "OnPlayerDisconnected:a",
            "OnPlayerLeft:a", "OnMatchClosing", "Admit:a"], spot.Calls);
    }

    [Fact]
    public async Task OnlyTheNewNameRunsWhenBothAreOverridden()
    {
        var spot = new BothNamesSpot();
        var run = Start(spot);
        await run.Join("a");
        Assert.Equal(["Configure", "Initialize", "Joined:a"], spot.Calls);
    }

    [Fact]
    public void SpotWithoutCaptureOrInterestIsRejectedAtConfiguration()
    {
        var error = Assert.Throws<InvalidOperationException>(() => Start(new NoCaptureSpot()));
        Assert.Contains("Capture()", error.Message);
    }

    // ---- snapshots, wire (03 section 1, 12, 13) ----

    [Fact]
    public async Task AnchorCarriesSnapshotUs()
    {
        var run = Start(new GameSpot());
        await run.Join("a");
        run.Tick(3);
        var snapshot = Assert.IsType<NetworkSyncSnapshotV1<int>>(run.Sent("a")[0]);
        Assert.Equal(50_000UL, snapshot.Anchor.SnapshotUs);
        var json = JsonSerializer.Serialize(snapshot.Anchor);
        Assert.Contains("\"snapshot_us\":50000", json);
    }

    [Fact]
    public void AnchorOmitsSnapshotUsWhenAbsent()
    {
        var json = JsonSerializer.Serialize(new AnchorV1("m", 1, 2, 33_334, 5));
        Assert.DoesNotContain("snapshot_us", json);
    }

    [Theory]
    [InlineData(20, 50_000UL)]
    [InlineData(30, 33_334UL)]
    public async Task SnapshotUsIsCeilingOfOneSecondOverSnapshotRate(int rate, ulong expected)
    {
        var run = Start(new GameSpot { Opts = new() { SnapshotRate = rate } });
        await run.Join("a");
        run.Tick(3);
        Assert.Equal(expected, ((NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!).Anchor.SnapshotUs);
    }

    [Fact]
    public async Task WithoutDeltaEncoderEverySnapshotIsFullEvenAfterAck()
    {
        var run = Start(new GameSpot());
        await run.Join("a");
        run.Tick(3);
        var first = (NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!;
        run.Input("a", 4, 1, lastSnapshotTick: first.Anchor.Tick);
        run.Tick(6);
        Assert.All(run.Sent("a"), message => Assert.IsType<NetworkSyncSnapshotV1<int>>(message));
    }

    [Fact]
    public async Task DeltaIsSentOnlyAfterTheClientAcknowledgesABaseline()
    {
        var spot = new DeltaSpot { State = 1000 };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(3);
        var first = Assert.IsType<NetworkSyncSnapshotV1<int>>(run.Sent("a")[0]); // first snapshot is full
        spot.State = 1005;
        run.Tick(3); // no acknowledgement yet
        Assert.All(run.Sent("a"), message => Assert.IsType<NetworkSyncSnapshotV1<int>>(message));

        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: first.Anchor.Tick);
        spot.State = 1007;
        run.Tick(3);
        var delta = run.Sent("a").OfType<NetworkSyncDeltaSnapshotV1<int>>().First();
        Assert.Equal(first.Anchor.Tick, delta.BaseTick);
        Assert.Equal(1007 - 1000, delta.Delta);
        // The Framework serializes by the static type, so both forms must be sent as their concrete types.
        Assert.DoesNotContain(typeof(object), FakeProxy.SentTypesOf(run.Session("a")));
    }

    [Fact]
    public async Task DeltaJsonHasBaseTickAndDeltaButNoState()
    {
        var spot = new DeltaSpot { State = 100_000 };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(3);
        var first = (NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!;
        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: first.Anchor.Tick);
        spot.State = 100_001;
        run.Tick(3);
        var json = JsonSerializer.Serialize(run.Sent("a").OfType<NetworkSyncDeltaSnapshotV1<int>>().First(),
            new JsonSerializerOptions(JsonSerializerDefaults.Web)); // the Framework profile names properties in camelCase
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        Assert.True(root.TryGetProperty("base_tick", out _));
        Assert.True(root.TryGetProperty("delta", out _));
        Assert.False(root.TryGetProperty("state", out _));
    }

    [Fact]
    public async Task UnknownOrMissingAcknowledgementFallsBackToFullState()
    {
        var spot = new DeltaSpot { State = 100_000 };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(3);
        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: 9_999); // a tick the server never sent
        spot.State = 100_001;
        run.Tick(3);
        Assert.DoesNotContain(run.Sent("a"), message => message is NetworkSyncDeltaSnapshotV1<int>);

        var before = run.Sent("a").Count;
        var sentTick = ((NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!).Anchor.Tick;
        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: sentTick);
        run.Tick(3);
        Assert.Contains(run.Sent("a").Skip(before), message => message is NetworkSyncDeltaSnapshotV1<int>);

        before = run.Sent("a").Count;
        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: null); // the client lost its baseline (reconnect)
        spot.State = 100_002;
        run.Tick(3);
        Assert.All(run.Sent("a").Skip(before), message => Assert.IsType<NetworkSyncSnapshotV1<int>>(message));
    }

    [Fact]
    public async Task DeltaNotSmallerThanTheStateIsNotSent()
    {
        var spot = new DeltaSpot { State = 7, DeltaOverride = 123_456_789 };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(3);
        var first = (NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!;
        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: first.Anchor.Tick);
        run.Tick(3);
        Assert.All(run.Sent("a"), message => Assert.IsType<NetworkSyncSnapshotV1<int>>(message));
    }

    [Fact]
    public async Task BaselineOlderThanTheRetentionRangeFallsBackToFullState()
    {
        var spot = new DeltaSpot { State = 100_000 };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(3);
        var first = (NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!;
        run.Tick(60); // two seconds without acknowledgements; the first snapshot leaves the range
        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: first.Anchor.Tick);
        run.Tick(3);
        Assert.DoesNotContain(run.Sent("a"), message => message is NetworkSyncDeltaSnapshotV1<int>);
    }

    [Fact]
    public async Task EachRecipientHasItsOwnBaseline()
    {
        var spot = new DeltaSpot { State = 100_000 };
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(3);
        var first = (NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!;
        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: first.Anchor.Tick);
        spot.State = 100_001;
        run.Tick(3);
        Assert.Contains(run.Sent("a"), message => message is NetworkSyncDeltaSnapshotV1<int>);
        Assert.DoesNotContain(run.Sent("b"), message => message is NetworkSyncDeltaSnapshotV1<int>);
    }

    [Fact]
    public async Task RejoiningRecipientGetsAFullStateFirst()
    {
        var spot = new DeltaSpot { State = 100_000 };
        var run = Start(spot);
        await run.Join("a");
        run.Tick(3);
        var first = (NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!;
        await run.Lifecycle.OnLeaveActorAsync(run.Actor("a"), default);
        await run.Join("a");
        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: first.Anchor.Tick);
        run.Tick(3);
        Assert.IsType<NetworkSyncSnapshotV1<int>>(run.Sent("a")[0]);
    }

    [Fact]
    public async Task InterestSpotGivesEachRecipientItsOwnStateAndSkipsCapture()
    {
        var spot = new InterestSpot();
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(3);
        Assert.Equal(1, Assert.IsType<NetworkSyncSnapshotV1<int>>(run.Sent("a")[0]).State);
        Assert.Equal(2, Assert.IsType<NetworkSyncSnapshotV1<int>>(run.Sent("b")[0]).State);
        Assert.Equal(0, spot.FullCaptures);
        Assert.Equal(run.Sent("a").Count, spot.CaptureForCalls["a"]);
    }

    [Fact]
    public async Task InterestAndDeltaWorkTogetherPerRecipient()
    {
        var spot = new InterestDeltaSpot();
        var run = Start(spot);
        await run.Join("a");
        await run.Join("b");
        run.Tick(3);
        var first = (NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!;
        run.Input("a", run.LatestTick + 1, 1, lastSnapshotTick: first.Anchor.Tick);
        spot.Bonus = 5;
        run.Tick(3);
        var delta = run.Sent("a").OfType<NetworkSyncDeltaSnapshotV1<int>>().First();
        Assert.Equal(5, delta.Delta); // a's own baseline (100_001 -> 100_006)
        Assert.DoesNotContain(run.Sent("b"), message => message is NetworkSyncDeltaSnapshotV1<int>);
    }

    [Fact]
    public async Task SpotWithoutInterestGivesEveryRecipientTheSameState()
    {
        var run = Start(new GameSpot { State = 77 });
        await run.Join("a");
        await run.Join("b");
        run.Tick(3);
        Assert.Equal(77, ((NetworkSyncSnapshotV1<int>)run.Sent("a")[0]!).State);
        Assert.Equal(77, ((NetworkSyncSnapshotV1<int>)run.Sent("b")[0]!).State);
    }

    // ---- harness ----

    private static Run Start(IZLinkSpot spot)
    {
        spot.Configure();
        spot.OnInitializeAsync(default).AsTask().GetAwaiter().GetResult();
        return new Run((IRigged)spot);
    }

    public interface IRigged
    {
        Rig Rig { get; }
        long LastTick { get; }
        void RunTimer();
        void Deliver(IZLinkActor actor, object message);
    }

    public sealed class Rig
    {
        public ManualTime Clock { get; } = new();
        public Dictionary<string, IZLinkBoundSession> Sessions { get; } = [];
        public IZLinkSpotContext Context { get; } = FakeProxy.Make<IZLinkSpotContext>(("get_SpotId", "match"));

        public IZLinkBoundSession SessionFor(IZLinkActor actor)
        {
            var id = actor.Context.ActorId;
            if (!Sessions.TryGetValue(id, out var session))
                Sessions[id] = session = FakeProxy.Make<IZLinkBoundSession>();
            return session;
        }
    }

    private sealed class Run(IRigged spot)
    {
        public long LatestTick { get; private set; }
        public IZLinkSpotActorMembershipLifecycle<IZLinkActor> Lifecycle =>
            (IZLinkSpotActorMembershipLifecycle<IZLinkActor>)spot;

        public IZLinkActor Actor(string id) => FakeProxy.Make<IZLinkActor>(
            ("get_Context", FakeProxy.Make<IZLinkActorContext>(("get_ActorId", id))));

        public async Task Join(string id) => await Lifecycle.OnJoinedActorAsync(Actor(id), default);

        public object Session(string id) => spot.Rig.Sessions[id];

        public IReadOnlyList<object?> Sent(string id) => FakeProxy.SentBy(spot.Rig.Sessions[id]);

        public void Tick(int count)
        {
            for (var i = 0; i < count; i++)
            {
                spot.Rig.Clock.Advance(TickLength);
                spot.RunTimer();
                LatestTick = spot.LastTick;
            }
        }

        public void Input(string id, long targetTick, int input, ulong? lastSnapshotTick = null,
            ActionV1<int>[]? actions = null) =>
            spot.Deliver(Actor(id), new NetworkSyncInputV1<int, int>("match", 1, (ulong)targetTick, 1, lastSnapshotTick, input, actions ?? []));
    }

    public record StepRecord(long Epoch, long Tick, TimeSpan DeltaTime, PlayerRecord[] Players);

    public record PlayerRecord(string ActorId, int Input, NetworkSyncInputSource Source, long? LastAppliedInputTick,
        RecordedAction[] Actions)
    {
        public RecordedAction[] ActionsCopy => Actions;
        public NetworkSyncAction<int>[] Raw { get; init; } = [];
    }

    public record RecordedAction(ulong Id, int Payload, NetworkSyncActionValidation? Validation, bool RewoundOk);

    public abstract class GameBase(Rig rig)
        : NetworkSyncSpot<GameBase, IZLinkActor, int, int, int>(rig.Context, NullLogger.Instance, rig.SessionFor, rig.Clock),
            IRigged
    {
        public int OptionsReads;
        public int State;
        public NetworkSyncOptions Opts { get; init; } = new();
        public List<string> Calls { get; } = [];
        public List<StepRecord> Steps { get; } = [];

        public Rig Rig => rig;
        public long LastTick { get; private set; }

        public void RunTimer() => typeof(NetworkSyncSpot<GameBase, IZLinkActor, int, int, int>)
            .GetMethod("OnTimer", BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(this, null);

        public void Deliver(IZLinkActor actor, object message) =>
            typeof(NetworkSyncSpot<GameBase, IZLinkActor, int, int, int>)
                .GetMethod("ReceiveInput", BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(this, [actor, message]);

        protected override NetworkSyncOptions Options
        {
            get
            {
                OptionsReads++;
                return Opts;
            }
        }

        public override void Step(in NetworkSyncStep<int, int> step)
        {
            LastTick = step.Tick;
            var players = new PlayerRecord[step.Players.Length];
            for (var i = 0; i < players.Length; i++)
            {
                var p = step.Players[i];
                var raw = new NetworkSyncAction<int>[p.Actions.Length];
                var actions = new RecordedAction[raw.Length];
                for (var j = 0; j < raw.Length; j++)
                {
                    raw[j] = p.Actions[j];
                    actions[j] = new(raw[j].Id, raw[j].Payload, raw[j].Validation, raw[j].TryGetRewound<int>(out _));
                }
                players[i] = new(p.ActorId, p.Input, p.Source, p.LastAppliedInputTick, actions) { Raw = raw };
            }
            Steps.Add(new(step.Epoch, step.Tick, step.DeltaTime, players));
        }

        public override int Capture() => State;
    }

    public sealed class GameSpot(Rig? rig = null) : GameBase(rig ?? new())
    {
        protected override void Configure() => Calls.Add("Configure");
        protected override ValueTask OnInitializeAsync(CancellationToken ct)
        {
            Calls.Add("Initialize");
            return ValueTask.CompletedTask;
        }

        protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId, ZLinkMessage request, CancellationToken ct)
        {
            Calls.Add("Join:" + actorId);
            return ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());
        }

        protected override ValueTask OnJoinedActorAsync(IZLinkActor actor, CancellationToken ct) =>
            Record("Joined:", actor);

        protected override ValueTask OnLeaveActorAsync(IZLinkActor actor, CancellationToken ct) =>
            Record("Leave:", actor);

        protected override ValueTask OnDisconnectActorAsync(IZLinkActor actor, CancellationToken ct) =>
            Record("Disconnect:", actor);

        protected override ValueTask OnClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct)
        {
            Calls.Add("Closing");
            return ValueTask.CompletedTask;
        }

        private ValueTask Record(string name, IZLinkActor actor)
        {
            Calls.Add(name + actor.Context.ActorId);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class MissingSpot(Rig? rig = null) : GameBase(rig ?? new())
    {
        public override int MissingInput(string actorId) => 99;
    }

#pragma warning disable CS0618 // The obsolete names are what these Spots test.
    public sealed class LegacyGameSpot(Rig? rig = null) : GameBase(rig ?? new())
    {
        protected override void ConfigureMatch(NetworkSyncMatchBuilder match) => Calls.Add("ConfigureMatch");
        protected override ValueTask OnMatchInitializeAsync(CancellationToken ct)
        {
            Calls.Add("OnMatchInitialize");
            return ValueTask.CompletedTask;
        }

        protected override ValueTask<ZLinkSpotActorJoinResult> AdmitPlayerAsync(
            string actorId, ZLinkMessage request, CancellationToken ct)
        {
            Calls.Add("Admit:" + actorId);
            return ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());
        }

        protected override ValueTask OnPlayerJoinedAsync(IZLinkActor actor, CancellationToken ct) =>
            Record("OnPlayerJoined:", actor);

        protected override ValueTask OnPlayerLeftAsync(IZLinkActor actor, CancellationToken ct) =>
            Record("OnPlayerLeft:", actor);

        protected override ValueTask OnPlayerDisconnectedAsync(IZLinkActor actor, CancellationToken ct) =>
            Record("OnPlayerDisconnected:", actor);

        protected override ValueTask OnMatchClosingAsync(ZLinkSpotClosingContext context, CancellationToken ct)
        {
            Calls.Add("OnMatchClosing");
            return ValueTask.CompletedTask;
        }

        protected override int GetMissingInput(string actorId) => 42;

        private ValueTask Record(string name, IZLinkActor actor)
        {
            Calls.Add(name + actor.Context.ActorId);
            return ValueTask.CompletedTask;
        }
    }

    public sealed class BothNamesSpot(Rig? rig = null) : GameBase(rig ?? new())
    {
        protected override void Configure() => Calls.Add("Configure");
        protected override void ConfigureMatch(NetworkSyncMatchBuilder match) => Calls.Add("ConfigureMatch");
        protected override ValueTask OnInitializeAsync(CancellationToken ct)
        {
            Calls.Add("Initialize");
            return ValueTask.CompletedTask;
        }

        protected override ValueTask OnMatchInitializeAsync(CancellationToken ct)
        {
            Calls.Add("OnMatchInitialize");
            return ValueTask.CompletedTask;
        }

        protected override ValueTask OnJoinedActorAsync(IZLinkActor actor, CancellationToken ct)
        {
            Calls.Add("Joined:" + actor.Context.ActorId);
            return ValueTask.CompletedTask;
        }

        protected override ValueTask OnPlayerJoinedAsync(IZLinkActor actor, CancellationToken ct)
        {
            Calls.Add("OnPlayerJoined:" + actor.Context.ActorId);
            return ValueTask.CompletedTask;
        }
    }
#pragma warning restore CS0618

    public sealed class RewindSpot(Rig? rig = null) : GameBase(rig ?? new()), INetworkSyncRewindable<int>
    {
        public int RewindCaptures;
        public int CaptureRewind() => ++RewindCaptures;

        public void TryMismatchedType() =>
            Steps.SelectMany(step => step.Players).SelectMany(player => player.Raw).First()
                .TryGetRewound<string>(out _);
    }

    public sealed class NoCaptureSpot(Rig? rig = null)
        : NetworkSyncSpot<NoCaptureSpot, IZLinkActor, int, int, int>(
            (rig ??= new()).Context, NullLogger.Instance, rig.SessionFor, rig.Clock)
    {
        public override void Step(in NetworkSyncStep<int, int> step)
        {
        }
    }

    public class DeltaSpot(Rig? rig = null) : GameBase(rig ?? new()), INetworkSyncDeltaEncoder<int, int>
    {
        public int? DeltaOverride;
        public int Diff(int previous, int current) => DeltaOverride ?? current - previous;
    }

    public sealed class InterestSpot(Rig? rig = null) : GameBase(rig ?? new()), INetworkSyncInterest<int>
    {
        public int FullCaptures;
        public Dictionary<string, int> CaptureForCalls { get; } = [];

        public override int Capture() => ++FullCaptures;

        public int CaptureFor(string recipientActorId)
        {
            CaptureForCalls[recipientActorId] = CaptureForCalls.GetValueOrDefault(recipientActorId) + 1;
            return recipientActorId == "a" ? 1 : 2;
        }
    }

    public sealed class InterestDeltaSpot(Rig? rig = null)
        : GameBase(rig ?? new()), INetworkSyncInterest<int>, INetworkSyncDeltaEncoder<int, int>
    {
        public int Bonus;
        public int CaptureFor(string recipientActorId) => 100_000 + (recipientActorId == "a" ? 1 : 2) + Bonus;
        public int Diff(int previous, int current) => current - previous;
    }
}
