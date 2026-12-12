#if NETWORK_SYNC
using System.Diagnostics;
using MyGame.Shared;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.NetworkSync;

namespace MyGame.E2E;

internal static class NetworkSyncScenario
{
    public static async Task PlayAsync(string endpoint, RunOutcome outcome, CancellationToken ct)
    {
        var suffix = Guid.NewGuid().ToString("N");
        await using var first = await GameClient.ConnectAsync(outcome, endpoint, "p1-" + suffix, ct, ZlinkStreamDispatchMode.Manual);
        await using var second = await GameClient.ConnectAsync(outcome, endpoint, "p2-" + suffix, ct, ZlinkStreamDispatchMode.Manual);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadline.CancelAfter(TimeSpan.FromSeconds(10));
        var stop = deadline.Token;

        var firstMatch = first.WaitAsync<MatchFound>(_ => true, stop);
        var secondMatch = second.WaitAsync<MatchFound>(_ => true, stop);
        await first.QueueAsync(stop);
        await second.QueueAsync(stop);
        var matches = Task.WhenAll(firstMatch, secondMatch);
        await DispatchUntilAsync(matches, first, second, stop);
        var found = await matches;
        Require(found[0].RoomId == found[1].RoomId, "Players joined different rooms.");

        var sentShot = new ShotTick();
        using var sender = new NetworkSyncClient<Vec3, Vec3, RoomSyncObject>().WithPrediction(sentShot);
        using var peer = new NetworkSyncClient<Vec3, Vec3, RoomSyncObject>();
        sender.Attach(first.Connector, found[0].RoomId);
        peer.Attach(second.Connector, found[0].RoomId);
        var clock = Stopwatch.StartNew();
        var previous = TimeSpan.Zero;

        Dictionary<string, NetworkSyncObjectSample<RoomSyncObject>> baseline;
        while (true)
        {
            var (senderFrame, peerFrame) = await FrameAsync(default);
            baseline = Players(sender.Objects);
            if (senderFrame.HasState && peerFrame.HasState &&
                sender.Objects.TryGet(new NetworkSyncObjectId(GameNames.RoomObjectId), out var room) &&
                room.To.Room?.Phase == MatchPhase.Playing &&
                baseline.Count == GameNames.PlayersPerRoom && Players(peer.Objects).Count == GameNames.PlayersPerRoom)
                break;
            await Task.Delay(5, stop);
        }
        Require(baseline.Values.All(sample => sample.To.Player is { Hp: GameNames.InitialHp, LastSequence: 0 }),
            "The room did not publish both players at their starting state.");

        var legacy = first.ActionAsync(new MoveRequest(new Vec3(1, 0, 0), 1), stop);
        await DispatchUntilAsync(legacy, first, second, stop);
        Require(await legacy is ActionRejected { Reason: Rejection.PacketNotAllowed },
            "The sync profile allowed a legacy movement event.");

        var original = baseline[first.PlayerId].To.Player!;
        var opponent = baseline[second.PlayerId].To.Player!;
        sender.Fire(opponent.Position - original.Position);
        while (true)
        {
            await FrameAsync(sentShot.Target is null ? new Vec3(1, 0, 0) : default);
            if (sentShot.Target is { } target)
            {
                var local = Players(sender.Objects);
                var remote = Players(peer.Objects);
                foreach (var (id, sample) in local.Concat(remote))
                {
                    if (sample.FromTick < target)
                        Require(sample.From.Player == baseline[id].To.Player, "A player changed before the target tick.");
                    if (sample.ToTick < target)
                        Require(sample.To.Player == baseline[id].To.Player, "A player changed before the target tick.");
                }

                if (local.TryGetValue(first.PlayerId, out var moved) && moved.ToTick >= target &&
                    moved.To.Player!.Position.X > original.Position.X &&
                    local.TryGetValue(second.PlayerId, out var hit) && hit.ToTick >= target &&
                    hit.To.Player!.Hp == opponent.Hp - GameNames.ShotDamage &&
                    remote.TryGetValue(first.PlayerId, out var remoteMove) &&
                    remote.TryGetValue(second.PlayerId, out var remoteHit) &&
                    remoteMove.ToTick == moved.ToTick && remoteHit.ToTick == hit.ToTick)
                {
                    Require(moved.To.Player == remoteMove.To.Player && hit.To.Player == remoteHit.To.Player,
                        "Clients received different player values for the same tick.");
                    Console.WriteLine($"network-sync: movement and one shot from target tick {target}, observed by both clients");
                    return;
                }
            }
            await Task.Delay(5, stop);
        }

        async ValueTask<(NetworkSyncFrame Sender, NetworkSyncFrame Peer)> FrameAsync(Vec3 input)
        {
            await first.Connector.Dispatch.Async(stop);
            await second.Connector.Dispatch.Async(stop);
            var now = clock.Elapsed;
            var elapsed = now - previous;
            previous = now;
            return (await sender.Advance(elapsed, input, stop), await peer.Advance(elapsed, default, stop));
        }
    }

    private static async Task DispatchUntilAsync(Task result, GameClient first, GameClient second, CancellationToken ct)
    {
        while (!result.IsCompleted)
        {
            await first.Connector.Dispatch.Async(ct);
            await second.Connector.Dispatch.Async(ct);
            if (!result.IsCompleted)
                await Task.Delay(5, ct);
        }
    }

    private static Dictionary<string, NetworkSyncObjectSample<RoomSyncObject>> Players(NetworkSyncObjects<RoomSyncObject> objects)
    {
        var players = new Dictionary<string, NetworkSyncObjectSample<RoomSyncObject>>(StringComparer.Ordinal);
        foreach (var id in objects)
            if (objects.TryGet(id, out var sample) && sample.To.Player is { } player)
                players.Add(player.PlayerId, sample);
        return players;
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
            throw new InvalidOperationException(message);
    }

    private sealed class ShotTick : INetworkSyncPredictor<Vec3, Vec3, RoomSyncObject>
    {
        public ulong? Target { get; private set; }
        public byte[] Save() => Array.Empty<byte>();
        public void Restore(NetworkSyncObjectId id, RoomSyncObject? server) { }
        public bool Matches(NetworkSyncObjectId id, RoomSyncObject? server, byte[] predicted) => true;

        public void RunTick(in NetworkSyncPredictionTick<Vec3, Vec3> tick)
        {
            if (!tick.IsReplay && !tick.Actions.IsEmpty)
                Target = tick.Tick;
        }
    }
}
#endif
