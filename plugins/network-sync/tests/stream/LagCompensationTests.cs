using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.NetworkSync.Server;
using Zlink.NetworkSync.Simulation;
using Xunit;

namespace Zlink.NetworkSync.Interop;

public sealed class LagCompensationTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task RenderedTargetPositionHitsWithRewind(int profileIndex)
    {
        var profile = NetworkProfile.All[profileIndex];
        var (match, spot, client, shooter) = await StartAsync(profile);
        using (client)
        {
            ulong tick = 0;
            var fired = false;
            for (ulong at = 10_000; at <= 2_000_000 && !fired; at += 10_000)
            {
                while (match.TickDeadline(tick + 1) <= at)
                    await match.TickAsync(match.TickDeadline(++tick));
                await match.AdvanceAsync(at);
                await client.Update();
                if (client.TryGetInterpolation(out var pair) && pair.FromTick < pair.ToTick)
                {
                    var rendered = pair.From + (pair.To - pair.From) * pair.Ratio;
                    var aim = Math.Round(rendered);
                    Assert.True(await client.SendInputAsync(0, [(int)aim]));
                    fired = true;
                }
            }

            Assert.True(fired, $"No interpolation pair under {profile.Name}.");
            await RunUntilShotAsync(match, spot, firstTick: tick + 1);
            var shot = Assert.Single(spot.Shots);
            Assert.Equal(NetworkSyncActionValidationStatus.Accepted, shot.Status);
            Assert.True(shot.Rewound);
            Assert.True(shot.Hit);
            Assert.False(shot.CurrentPositionWouldHit);
            Assert.Equal(shooter.Actor.Context.ActorId, shot.Shooter);
        }
    }

    [Theory]
    [InlineData(NetworkSyncRewindFailurePolicy.Current, NetworkSyncActionValidationStatus.Current, true)]
    [InlineData(NetworkSyncRewindFailurePolicy.Reject, NetworkSyncActionValidationStatus.Rejected, false)]
    public async Task ViewOlderThanTwoHundredMillisecondsUsesConfiguredPolicy(
        NetworkSyncRewindFailurePolicy policy, NetworkSyncActionValidationStatus status, bool actionApplied)
    {
        var (match, spot, peer) = await StartRawAsync(NetworkProfile.All[0], policy,
            TimeSpan.FromSeconds(1), snapshotRate: 20);
        var controlPeer = await match.JoinAsync("control");
        var snapshot = await PrimeAsync(match, peer);
        var controlSnapshot = controlPeer.Snapshots[^1];
        Assert.Equal(snapshot.Anchor.Tick, controlSnapshot.Anchor.Tick);
        SendInputAndAction(peer, snapshot, match.Now, 5,
            new NetworkSyncView { FromTick = snapshot.Anchor.Tick - 6, ToTick = snapshot.Anchor.Tick - 5, FractionQ16 = 32768 });
        SendInputAndAction(controlPeer, controlSnapshot, match.Now, 6,
            new NetworkSyncView
            {
                FromTick = controlSnapshot.Anchor.Tick - 2,
                ToTick = controlSnapshot.Anchor.Tick - 1,
                FractionQ16 = 32768,
            });
        await RunUntilShotCountAsync(match, spot, 2);
        var observed = spot.Shots.Single(shot => shot.Shooter == "shooter");
        var claimedTime = (double)snapshot.Anchor.Tick - 5.5;
        Assert.True(observed.ValidationFromTick - claimedTime > 4,
            $"The claim at tick {claimedTime} must be more than 200 ms behind server arrival tick {observed.ValidationFromTick}.");
        if (actionApplied)
        {
            Assert.Equal(status, observed.Status);
            Assert.False(observed.Rewound);
        }
        else
        {
            Assert.Equal(status, observed.Status);
            Assert.False(observed.Applied);
        }
        Assert.Equal(actionApplied, observed.Applied);

        var accepted = spot.Shots.Single(shot => shot.Shooter == "control");
        Assert.Equal(NetworkSyncActionValidationStatus.Accepted, accepted.Status);
        Assert.True(accepted.Applied);
    }

    [Fact]
    public async Task UnsentSnapshotTickIsRejected()
    {
        var (match, spot, peer) = await StartRawAsync(NetworkProfile.All[1], NetworkSyncRewindFailurePolicy.Reject);
        var controlPeer = await match.JoinAsync("control");
        var snapshot = await PrimeAsync(match, peer);
        var controlSnapshot = controlPeer.Snapshots[^1];
        var sentTicks = peer.Snapshots.Select(item => item.Anchor.Tick).Distinct().Order().ToArray();
        var to = sentTicks[^1];
        var from = to - 2;
        Assert.Contains(from, sentTicks);
        Assert.Contains(to, sentTicks);
        Assert.DoesNotContain(from + 1, sentTicks);
        SendInputAndAction(peer, snapshot, match.Now, 6,
            new NetworkSyncView { FromTick = from + 1, ToTick = to, FractionQ16 = 32768 });
        var controlTicks = controlPeer.Snapshots.Select(item => item.Anchor.Tick).Distinct().Order().ToArray();
        var controlTo = controlTicks[^1];
        var controlFrom = controlTo - 2;
        Assert.Equal(to, controlTo);
        Assert.Equal(from, controlFrom);
        Assert.Contains(controlFrom, controlTicks);
        Assert.Contains(controlTo, controlTicks);
        SendInputAndAction(controlPeer, controlSnapshot, match.Now, 7,
            new NetworkSyncView { FromTick = controlFrom, ToTick = controlTo, FractionQ16 = 32768 });
        await RunUntilShotCountAsync(match, spot, 2);
        var rejected = spot.Shots.Single(shot => shot.Shooter == "shooter");
        Assert.Equal(NetworkSyncActionValidationStatus.Rejected, rejected.Status);
        Assert.False(rejected.Applied);

        var accepted = spot.Shots.Single(shot => shot.Shooter == "control");
        Assert.Equal(NetworkSyncActionValidationStatus.Accepted, accepted.Status);
        Assert.True(accepted.Applied);
    }

    [Fact]
    public async Task ClientTimestampDoesNotChangeRewindValidation()
    {
        var (firstMatch, firstSpot, firstPeer) = await StartRawAsync(NetworkProfile.All[1], NetworkSyncRewindFailurePolicy.Current);
        var firstSnapshot = await PrimeAsync(firstMatch, firstPeer);
        var firstFrom = firstPeer.Snapshots[^2].Anchor.Tick;
        var firstTo = firstPeer.Snapshots[^1].Anchor.Tick;
        var firstView = new NetworkSyncView { FromTick = firstFrom, ToTick = firstTo, FractionQ16 = 32768 };
        SendInputAndAction(firstPeer, firstSnapshot, firstMatch.Now, 7, firstView, t1Us: 0);
        await RunUntilShotAsync(firstMatch, firstSpot);
        var first = Assert.Single(firstSpot.Shots);
        Assert.Equal(NetworkSyncActionValidationStatus.Accepted, first.Status);

        var (secondMatch, secondSpot, secondPeer) = await StartRawAsync(NetworkProfile.All[1], NetworkSyncRewindFailurePolicy.Current);
        var secondSnapshot = await PrimeAsync(secondMatch, secondPeer);
        var secondView = new NetworkSyncView
        {
            FromTick = secondPeer.Snapshots[^2].Anchor.Tick,
            ToTick = secondPeer.Snapshots[^1].Anchor.Tick,
            FractionQ16 = 32768,
        };
        SendInputAndAction(secondPeer, secondSnapshot, secondMatch.Now, 7, secondView, t1Us: ulong.MaxValue);
        await RunUntilShotAsync(secondMatch, secondSpot);
        var second = Assert.Single(secondSpot.Shots);
        Assert.Equal(NetworkSyncActionValidationStatus.Accepted, second.Status);
        Assert.Equal(first.Status, second.Status);
        Assert.Equal(first.Rewound, second.Rewound);
        Assert.Equal(first.Hit, second.Hit);
        Assert.Equal(first.CurrentPositionWouldHit, second.CurrentPositionWouldHit);
        Assert.Equal(first.ValidationFromTick, second.ValidationFromTick);
        Assert.Equal(first.Fraction, second.Fraction);
    }

    private static async Task<(VirtualMatch Match, LagMatch Spot, NetworkSyncClient<int, int, int> Client,
        VirtualMatch.Peer Shooter)> StartAsync(NetworkProfile profile)
    {
        var match = new VirtualMatch(20, profile, (context, settings, logger) => new LagMatch(context, settings, logger, snapshotRate: 20));
        await match.StartAsync();
        var shooter = await match.JoinAsync("shooter");
        await match.JoinAsync("target");
        var client = new NetworkSyncClient<int, int, int>(() => match.Now);
        client.Attach(shooter.Connector(), MatchSettings.MatchId);
        return (match, (LagMatch)match.Spot, client, shooter);
    }

    private static async Task<(VirtualMatch Match, LagMatch Spot, VirtualMatch.Peer Peer)> StartRawAsync(
        NetworkProfile profile, NetworkSyncRewindFailurePolicy policy, TimeSpan? maxInterpolationDelay = null,
        int snapshotRate = 10)
    {
        var match = new VirtualMatch(20, profile, (context, settings, logger) =>
            new LagMatch(context, settings, logger, policy, maxInterpolationDelay, snapshotRate));
        await match.StartAsync();
        var peer = await match.JoinAsync("shooter");
        return (match, (LagMatch)match.Spot, peer);
    }

    private static async Task<NetworkSyncSnapshotV1<int>> PrimeAsync(VirtualMatch match, VirtualMatch.Peer peer)
    {
        for (ulong tick = 1; tick <= 14; tick++)
        {
            await match.TickAsync(match.TickDeadline(tick));
            await match.AdvanceAsync(match.TickDeadline(tick) + 50_000);
        }
        Assert.NotEmpty(peer.Snapshots);
        return peer.Snapshots[^1];
    }

    private static void SendInputAndAction(VirtualMatch.Peer peer, NetworkSyncSnapshotV1<int> snapshot,
        ulong now, ulong actionId, NetworkSyncView view, ulong? t1Us = null)
    {
        var input = new NetworkSyncInputV1<int, int>
        {
            MatchId = MatchSettings.MatchId,
            Epoch = snapshot.Anchor.Epoch,
            TargetTick = snapshot.Anchor.Tick + 8,
            T1Us = t1Us ?? now,
            LastSnapshotTick = snapshot.Anchor.Tick,
            Input = 0,
            Actions = [],
        };
        peer.Send(NetworkSyncPackets.Input, input.ToJson());
        peer.Send(NetworkSyncPackets.Actions, new NetworkSyncActionsV1<int>
        {
            MatchId = input.MatchId,
            Epoch = input.Epoch,
            TargetTick = input.TargetTick,
            Actions = [new NetworkSyncAction<int> { ActionId = actionId, Payload = 0, View = view }],
        }.ToJson());
    }

    private static async Task RunUntilShotAsync(VirtualMatch match, LagMatch spot, ulong firstTick = 15)
    {
        for (ulong tick = firstTick; tick <= firstTick + 30 && spot.Shots.Count == 0; tick++)
            await match.TickAsync(match.TickDeadline(tick));
        Assert.NotEmpty(spot.Shots);
    }

    private static async Task RunUntilShotCountAsync(VirtualMatch match, LagMatch spot, int count,
        ulong firstTick = 15)
    {
        for (ulong tick = firstTick; tick <= firstTick + 30 && spot.Shots.Count < count; tick++)
            await match.TickAsync(match.TickDeadline(tick));
        Assert.True(spot.Shots.Count >= count);
    }

    private sealed record ShotFrame(IReadOnlyDictionary<string, double> Positions);
    private sealed record ShotResult(string Shooter, NetworkSyncActionValidationStatus Status,
        long ValidationFromTick, double Fraction, bool Applied, bool Rewound, bool Hit, bool CurrentPositionWouldHit);

    private sealed class LagMatch : TestMatch, INetworkSyncRewindable<ShotFrame>
    {
        private readonly int _tickRate;
        private readonly NetworkSyncRewindFailurePolicy _policy;
        private readonly List<ShotResult> _shots = [];
        private readonly Dictionary<string, double> _positions = new(StringComparer.Ordinal);
        public IReadOnlyList<ShotResult> Shots => _shots;

        private readonly TimeSpan? _maxInterpolationDelay;
        private readonly int _snapshotRate;

        public LagMatch(IZLinkSpotContext context, MatchSettings settings, ILogger<TestMatch> logger,
            NetworkSyncRewindFailurePolicy policy = NetworkSyncRewindFailurePolicy.Current, TimeSpan? maxInterpolationDelay = null,
            int snapshotRate = 10)
            : base(context, settings, logger)
        {
            _tickRate = settings.TickRate;
            _policy = policy;
            _maxInterpolationDelay = maxInterpolationDelay;
            _snapshotRate = snapshotRate;
        }

        protected override ValueTask OnJoinedActorAsync(TestPlayer actor, CancellationToken ct)
        {
            _positions.Add(actor.Context.ActorId, 0);
            return base.OnJoinedActorAsync(actor, ct);
        }

        protected override NetworkSyncOptions Options => base.Options with
        {
            TickRate = _tickRate,
            SnapshotRate = _snapshotRate,
            RewindFailure = _policy,
        };

        internal override TimeSpan? MaxInterpolationDelay => _maxInterpolationDelay;

        ShotFrame INetworkSyncRewindable<ShotFrame>.CaptureRewind() => new(new Dictionary<string, double>(_positions));

        public override void Step(in NetworkSyncStep<int, int> step)
        {
            foreach (var actorId in _positions.Keys.ToArray())
                _positions[actorId] += 20;
            for (var playerIndex = 0; playerIndex < step.Players.Length; playerIndex++)
            {
                var player = step.Players[playerIndex];
                var targetId = _positions.ContainsKey("target") ? "target" : player.ActorId;
                var currentPosition = _positions[targetId];
                for (var i = 0; i < player.Actions.Length; i++)
                {
                    var action = player.Actions[i];
                    var status = action.Validation?.Status ?? NetworkSyncActionValidationStatus.Current;
                    if (status == NetworkSyncActionValidationStatus.Rejected)
                    {
                        _shots.Add(new(player.ActorId, status, action.Validation?.FromTick ?? -1,
                            action.Validation?.Fraction ?? 0,
                            false, false, false, false));
                        continue;
                    }
                    var rewind = action.TryGetRewound<ShotFrame>(out var frame);
                    var position = currentPosition;
                    if (rewind && frame.From.Positions.TryGetValue(targetId, out var from)
                        && frame.To.Positions.TryGetValue(targetId, out var to))
                        position = from + (to - from) * frame.Fraction;
                    else
                        rewind = false;
                    var hit = Math.Abs(action.Payload - position) <= 10;
                    var currentHit = Math.Abs(action.Payload - currentPosition) <= 10;
                    _shots.Add(new(player.ActorId, status, action.Validation?.FromTick ?? -1,
                        action.Validation?.Fraction ?? 0,
                        true, rewind, hit, currentHit));
                }
            }
        }

        public override int Capture() => (int)_positions[_positions.ContainsKey("target") ? "target" : _positions.Keys.First()];
    }
}
