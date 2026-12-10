using System.Text.Json;
using MyGame.Shared;

namespace MyGame.E2E;

internal static class Scenarios
{
    private static readonly string[] Order =
    [
        "matchmaking",
        "hit",
        "wall",
        "input",
        "reconnect",
        "update",
    ];
    internal static IReadOnlyList<string> All => Order;

    public static string[] Select(string? requested)
    {
        var selected = requested?.Split(',', StringSplitOptions.TrimEntries) ?? Order;
        string[] available = [.. Order, "network-sync"];
        if (
            selected.Length == 0
            || selected.Distinct().Count() != selected.Length
            || selected.Any(s => !available.Contains(s))
        )
            throw new ArgumentException(
                "Select distinct scenarios from " + string.Join(',', available)
            );
        return available.Where(selected.Contains).ToArray();
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
            throw new InvalidOperationException(message);
    }

    private static bool Equal<T>(T a, T b) =>
        JsonSerializer.Serialize(a) == JsonSerializer.Serialize(b);

    private static void SameState(RoomView before, RoomView after) =>
        Require(Equal(before with { NodeId = after.NodeId }, after), "Room state changed.");

    private static PlayerView Player(RoomView view, GameClient client) =>
        view.Players.Single(p => p.PlayerId == client.PlayerId);

    private static Task<RoomView> ViewAsync(GameClient client, CancellationToken ct) =>
        client.ViewAsync(_ => true, ct);

    public static async Task PlayAsync(
        string endpoint,
        string scenario,
        MatchRun run,
        CancellationToken ct
    )
    {
        if (scenario == "network-sync")
        {
#if NETWORK_SYNC_WIRE_TEST
            await NetworkSyncScenario.PlayAsync(endpoint, run.Outcome, ct);
            return;
#else
            throw new InvalidOperationException("The network-sync scenario requires the network-sync protocol source.");
#endif
        }
        if (scenario == "matchmaking")
        {
            await MatchmakingAsync(endpoint, run, ct);
            return;
        }
        var suffix = Guid.NewGuid().ToString("N");
        await using var p1 = await GameClient.ConnectAsync(
            run.Outcome,
            endpoint,
            "p1-" + suffix,
            ct
        );
        await using var p2 = await GameClient.ConnectAsync(
            run.Outcome,
            endpoint,
            "p2-" + suffix,
            ct
        );
        await p1.QueueAsync(ct);
        await p2.QueueAsync(ct);
        var found1 = await p1.WaitAsync<MatchFound>(_ => true, ct);
        var found2 = await p2.WaitAsync<MatchFound>(_ => true, ct);
        Require(found1.RoomId == found2.RoomId, "Same-mode players entered different rooms.");
        var ready1 = await p1.WaitAsync<RoomView>(
            v => v.Players.Length == GameNames.PlayersPerRoom,
            ct
        );
        var ready2 = await p2.WaitAsync<RoomView>(
            v => v.Players.Length == GameNames.PlayersPerRoom,
            ct
        );
        Require(
            Equal(ready1, ready2)
                && ready1.Phase == MatchPhase.Playing
                && ready1.Players.All(p => p.Hp == GameNames.InitialHp && p.LastSequence == 0),
            "Initial room state differs."
        );
        var session1 = await p1.SessionAsync(ct);
        var session2 = await p2.SessionAsync(ct);
        switch (scenario)
        {
            case "hit":
                await HitAsync(p1, p2, GameNames.InitialHp - GameNames.ShotDamage, ct);
                await ShootAsync(p1, new Vec3(0, 1, 0), ShotOutcome.Miss, ct);
                Require(
                    Player(await ViewAsync(p2, ct), p2).Hp == 75,
                    "An upward miss caused damage."
                );
                // The upper lane avoids both walls; the target is more than 80 units away.
                await WalkAsync(p1, new Vec3(5, 0, 18), ct);
                await WalkAsync(p1, new Vec3(5, 0, 65), ct);
                await WalkAsync(p2, new Vec3(52, 0, 65), ct);
                await WalkAsync(p2, new Vec3(95, 0, 65), ct);
                await ShootAsync(p1, await AimAsync(p1, p2, ct), ShotOutcome.Miss, ct);
                Require(
                    Player(await ViewAsync(p2, ct), p2).Hp == 75,
                    "An out-of-range ray caused damage."
                );
                await WalkAsync(p1, new Vec3(20, 0, 65), ct);
                for (var hp = 50; hp >= 0; hp -= GameNames.ShotDamage)
                    await HitAsync(p1, p2, hp, ct);
                await EndedAsync(p1, p2, ct);
                await RejectedAsync(
                    p1,
                    new MoveRequest(new(0, 0, 1), Next(await ViewAsync(p1, ct), p1)),
                    Rejection.MatchFinished,
                    ct
                );
                await RejectedAsync(
                    p1,
                    new ShootRequest(new(1, 0, 0), Next(await ViewAsync(p1, ct), p1)),
                    Rejection.MatchFinished,
                    ct
                );
                break;
            case "wall":
                await WalkAsync(p1, new Vec3(48, 0, 22), ct);
                await WalkAsync(p2, new Vec3(52, 0, 22), ct);
                var beforeWall = await ViewAsync(p2, ct);
                await ShootAsync(p1, await AimAsync(p1, p2, ct), ShotOutcome.BlockedByWall, ct);
                Require(
                    Player(await ViewAsync(p2, ct), p2).Hp == Player(beforeWall, p2).Hp,
                    "A wall-blocked ray caused damage."
                );
                await WalkAsync(p1, ArenaMap.Spawns[0], ct);
                await WalkAsync(p2, ArenaMap.Spawns[1], ct);
                await HitAsync(p1, p2, 75, ct);
                Console.WriteLine("wall: intervening wall blocks; wall behind target permits hit");
                break;
            case "input":
                await InputAsync(p1, p2, ct);
                break;
            case "reconnect":
                await WalkAsync(p2, new Vec3(54, 0, 18), ct);
                await HitAsync(p1, p2, 75, ct);
                var beforeReconnect = await ViewAsync(p2, ct);
                await p2.DisposeAsync();
                await using (
                    var again = await GameClient.ConnectAsync(
                        run.Outcome,
                        endpoint,
                        p2.PlayerId,
                        ct
                    )
                )
                {
                    await again.QueueAsync(ct);
                    SameState(beforeReconnect, await again.WaitAsync<RoomView>(_ => true, ct));
                    var identity = await again.SessionAsync(ct);
                    Require(
                        identity.SessionId != session2.SessionId
                            && identity.ActorId == session2.ActorId
                            && identity.ObjectGeneration == session2.ObjectGeneration,
                        "Reconnect changed Actor identity."
                    );
                    await MoveAsync(again, new Vec3(0, 0, 1), ct);
                    for (var hp = 50; hp >= 0; hp -= GameNames.ShotDamage)
                        await HitAsync(p1, again, hp, ct);
                    await EndedAsync(p1, again, ct);
                }
                await using (
                    var finished = await GameClient.ConnectAsync(
                        run.Outcome,
                        endpoint,
                        p2.PlayerId,
                        ct
                    )
                )
                {
                    await finished.QueueAsync(ct);
                    var restored = await finished.WaitAsync<RoomView>(_ => true, ct);
                    Require(
                        restored.Phase == MatchPhase.Finished
                            && restored.Winner == p1.PlayerId
                            && Player(restored, finished).Hp == 0,
                        "Finished reconnect lost winner or HP."
                    );
                }
                break;
            case "update":
                await MoveAsync(p1, new Vec3(0, 0, -1), ct);
                await HitAsync(p1, p2, 75, ct);
                var before = await ViewAsync(p1, ct);
                await run.DrainAsync(before.NodeId, ct);
                Require(
                    await p1.SessionAsync(ct) == session1 && await p2.SessionAsync(ct) == session2,
                    "Update changed session binding."
                );
                SameState(before, await p1.ViewAsync(v => v.NodeId != before.NodeId, ct));
                SameState(before, await p2.ViewAsync(v => v.NodeId != before.NodeId, ct));
                await run.ReplaceAsync(before.NodeId, ct);
                await NewMatchAsync(endpoint, run, before.NodeId, ct);
                await HitAsync(p1, p2, 50, ct);
                Require(
                    await p1.SessionAsync(ct) == session1 && await p2.SessionAsync(ct) == session2,
                    "Replacement changed session binding."
                );
                break;
        }
        Require(!p1.Disconnected && p1.Connector.IsConnected, "First player disconnected.");
        if (scenario != "reconnect")
            Require(!p2.Disconnected && p2.Connector.IsConnected, "Second player disconnected.");
    }

    private static long Next(RoomView view, GameClient client) =>
        Player(view, client).LastSequence + 1;

    private static async Task MatchmakingAsync(string endpoint, MatchRun run, CancellationToken ct)
    {
        var suffix = Guid.NewGuid().ToString("N");
        await using var rankedA = await GameClient.ConnectAsync(
            run.Outcome,
            endpoint,
            "ranked-a-" + suffix,
            ct
        );
        await using var casualA = await GameClient.ConnectAsync(
            run.Outcome,
            endpoint,
            "casual-a-" + suffix,
            ct
        );
        await using var rankedB = await GameClient.ConnectAsync(
            run.Outcome,
            endpoint,
            "ranked-b-" + suffix,
            ct
        );
        await using var casualB = await GameClient.ConnectAsync(
            run.Outcome,
            endpoint,
            "casual-b-" + suffix,
            ct
        );
        // Interleaving the queues exposes matchers that ignore the requested mode.
        await rankedA.QueueAsync(ct, "ranked");
        await casualA.QueueAsync(ct, "casual");
        await rankedB.QueueAsync(ct, "ranked");
        await casualB.QueueAsync(ct, "casual");
        var rankedRoom = await rankedA.WaitAsync<MatchFound>(_ => true, ct);
        var casualRoom = await casualA.WaitAsync<MatchFound>(_ => true, ct);
        Require(
            rankedRoom.RoomId == (await rankedB.WaitAsync<MatchFound>(_ => true, ct)).RoomId
                && casualRoom.RoomId == (await casualB.WaitAsync<MatchFound>(_ => true, ct)).RoomId
                && rankedRoom.RoomId != casualRoom.RoomId,
            "Different modes were not separated."
        );
        var ranked = await rankedA.WaitAsync<RoomView>(
            v => v.Players.Length == GameNames.PlayersPerRoom,
            ct
        );
        var casual = await casualA.WaitAsync<RoomView>(
            v => v.Players.Length == GameNames.PlayersPerRoom,
            ct
        );
        Require(
            ranked
                .Players.Select(p => p.PlayerId)
                .ToHashSet()
                .SetEquals(new[] { rankedA.PlayerId, rankedB.PlayerId })
                && casual
                    .Players.Select(p => p.PlayerId)
                    .ToHashSet()
                    .SetEquals(new[] { casualA.PlayerId, casualB.PlayerId })
                && ranked.Phase == MatchPhase.Playing
                && casual.Phase == MatchPhase.Playing
                && ranked
                    .Players.Concat(casual.Players)
                    .All(p => p.Hp == GameNames.InitialHp && p.LastSequence == 0),
            "Matched Room members or initial state differ."
        );
        var rejected = await rankedA.ActionAsync(new RoomAssignment(casualRoom.RoomId), ct);
        Require(
            rejected is ActionRejected { Reason: Rejection.PacketNotAllowed },
            "Session accepted an internal RoomAssignment."
        );
        SameState(ranked, await ViewAsync(rankedA, ct));
        Require(
            new[] { rankedA, rankedB, casualA, casualB }.All(p =>
                !p.Disconnected && p.Connector.IsConnected
            ),
            "Matchmaking disconnected a client."
        );
    }

    private static async Task NewMatchAsync(
        string endpoint,
        MatchRun run,
        string replacementId,
        CancellationToken ct
    )
    {
        var suffix = Guid.NewGuid().ToString("N");
        await using var a = await GameClient.ConnectAsync(
            run.Outcome,
            endpoint,
            "new-a-" + suffix,
            ct
        );
        await using var b = await GameClient.ConnectAsync(
            run.Outcome,
            endpoint,
            "new-b-" + suffix,
            ct
        );
        await a.QueueAsync(ct);
        await b.QueueAsync(ct);
        Require(
            (await a.WaitAsync<MatchFound>(_ => true, ct)).RoomId
                == (await b.WaitAsync<MatchFound>(_ => true, ct)).RoomId,
            "Replacement matchmaking failed."
        );
        var room = await a.WaitAsync<RoomView>(
            v => v.Players.Length == GameNames.PlayersPerRoom,
            ct
        );
        await b.WaitAsync<RoomView>(v => v.Players.Length == GameNames.PlayersPerRoom, ct);
        Require(room.NodeId == replacementId, "Replacement node did not accept the new room.");
    }

    private static async Task MoveAsync(GameClient client, Vec3 delta, CancellationToken ct)
    {
        var before = await ViewAsync(client, ct);
        var request = new MoveRequest(delta, Next(before, client));
        while (true)
        {
            var result = await client.ActionAsync(request, ct);
            if (result is ActionRejected { Reason: Rejection.MoveBudget, RetryAfterMs: > 0 } retry)
            {
                SameState(before, await ViewAsync(client, ct));
                await Task.Delay(retry.RetryAfterMs, ct);
                continue;
            }
            Require(
                result is MoveResult moved
                    && moved.Sequence == request.Sequence
                    && moved.Position == Player(before, client).Position + delta,
                $"Movement was not accepted: {result}; delta={delta}; before={Player(before, client)}."
            );
            var after = await ViewAsync(client, ct);
            Require(
                Player(after, client).LastSequence == request.Sequence,
                "Movement lost sequence."
            );
            Require(after.Players.All(p => p.Position.Y == 0), "Movement changed feet height.");
            return;
        }
    }

    private static async Task WalkAsync(GameClient client, Vec3 destination, CancellationToken ct)
    {
        var position = Player(await ViewAsync(client, ct), client).Position;
        while (position != destination)
        {
            var remaining = destination - position;
            // Admission order chooses spawn positions; cross X in the clear lane before changing Z.
            var delta =
                remaining.X != 0
                    ? new Vec3(Math.Clamp(remaining.X, -GameNames.MaxStep, GameNames.MaxStep), 0, 0)
                : remaining.Y != 0
                    ? new Vec3(0, Math.Clamp(remaining.Y, -GameNames.MaxStep, GameNames.MaxStep), 0)
                : new Vec3(0, 0, Math.Clamp(remaining.Z, -GameNames.MaxStep, GameNames.MaxStep));
            await MoveAsync(client, delta, ct);
            position = Player(await ViewAsync(client, ct), client).Position;
        }
    }

    private static async Task<Vec3> AimAsync(
        GameClient shooter,
        GameClient target,
        CancellationToken ct
    )
    {
        var view = await ViewAsync(shooter, ct);
        return Player(view, target).Position - Player(view, shooter).Position;
    }

    private static async Task<long> ShootAsync(
        GameClient shooter,
        Vec3 aim,
        string outcome,
        CancellationToken ct
    )
    {
        var before = await ViewAsync(shooter, ct);
        var request = new ShootRequest(aim, Next(before, shooter));
        while (true)
        {
            var result = await shooter.ActionAsync(request, ct);
            if (result is ShotRejected { Reason: Rejection.FireTooSoon, RetryAfterMs: > 0 } retry)
            {
                SameState(before, await ViewAsync(shooter, ct));
                await Task.Delay(retry.RetryAfterMs, ct);
                continue;
            }
            if (result is not ShotResult shot
                || shot.Outcome != outcome
                || shot.Sequence != request.Sequence)
                throw new InvalidOperationException($"Expected {outcome}, received {result}.");
            return shot.Sequence;
        }
    }

    private static async Task HitAsync(
        GameClient shooter,
        GameClient target,
        int hp,
        CancellationToken ct
    )
    {
        var sequence = await ShootAsync(
            shooter, await AimAsync(shooter, target, ct), ShotOutcome.Hit, ct
        );
        bool AfterShot(RoomView view) =>
            view.Players.Any(p => p.PlayerId == shooter.PlayerId && p.LastSequence == sequence);
        var a = await shooter.ViewAsync(AfterShot, ct);
        var b = await target.ViewAsync(AfterShot, ct);
        Require(Equal(a, b) && Player(a, target).Hp == hp, "Hit views or damage differ.");
    }

    private static async Task EndedAsync(GameClient a, GameClient b, CancellationToken ct)
    {
        Require(
            (await a.WaitAsync<MatchEnded>(_ => true, ct)).Winner == a.PlayerId
                && (await b.WaitAsync<MatchEnded>(_ => true, ct)).Winner == a.PlayerId,
            "Wrong match winner."
        );
        var view = await ViewAsync(a, ct);
        Require(
            view.Phase == MatchPhase.Finished && view.Winner == a.PlayerId,
            "Finished state differs."
        );
    }

    private static async Task RejectedAsync<T>(
        GameClient client,
        T request,
        string reason,
        CancellationToken ct
    )
    {
        var before = await ViewAsync(client, ct);
        var result = await client.ActionAsync(request, ct);
        Require(
            result is ActionRejected { RetryAfterMs: 0 } move && move.Reason == reason
                || result is ShotRejected { RetryAfterMs: 0 } shot && shot.Reason == reason,
            $"Expected rejection {reason}, received {result}."
        );
        SameState(before, await ViewAsync(client, ct));
        Console.WriteLine($"input rejected: {reason}; state unchanged");
    }

    private static async Task InputAsync(GameClient a, GameClient b, CancellationToken ct)
    {
        // Observe accepted movement without requiring a budget rejection between messages.
        await MoveAsync(a, new(0, 0, -2), ct);
        await MoveAsync(a, new(0, 0, -2), ct);

        var view = await ViewAsync(a, ct);
        var sequence = Player(view, a).LastSequence;
        await RejectedAsync(
            a,
            new MoveRequest(new(0, 0, 1), sequence),
            Rejection.StaleSequence,
            ct
        );
        await RejectedAsync(
            a,
            new ShootRequest(new(1, 0, 0), sequence - 1),
            Rejection.StaleSequence,
            ct
        );
        await RejectedAsync(
            a,
            new MoveRequest(new(GameNames.MaxStep + 1, 0, 0), sequence + 1),
            Rejection.StepTooLarge,
            ct
        );
        await RejectedAsync(
            a,
            new MoveRequest(new(0, 1, 0), sequence + 1),
            Rejection.VerticalMove,
            ct
        );
        await RejectedAsync(
            a,
            new MoveRequest(new(0, -1, 0), sequence + 1),
            Rejection.VerticalMove,
            ct
        );
        await WalkAsync(a, new Vec3(Player(view, a).Position.X, 0, 0), ct);
        sequence = Player(await ViewAsync(a, ct), a).LastSequence;
        await RejectedAsync(
            a,
            new MoveRequest(new(0, 0, -1), sequence + 1),
            Rejection.OutsideMap,
            ct
        );
        await RejectedAsync(a, new ShootRequest(default, sequence + 1), Rejection.InvalidAim, ct);
        await WalkAsync(a, new Vec3(48, 0, 22), ct);
        sequence = Next(await ViewAsync(a, ct), a);
        await RejectedAsync(
            a,
            new MoveRequest(new(2, 0, 0), sequence),
            Rejection.MoveBlockedByWall,
            ct
        );
        var beforeFire = await ViewAsync(a, ct);
        var shotSequence = Next(beforeFire, a);
        await ShootAsync(a, new(0, 1, 0), ShotOutcome.Miss, ct);
        await RejectedAsync(
            a,
            new ShootRequest(new(0, 1, 0), shotSequence),
            Rejection.StaleSequence,
            ct
        );
        var afterFire = await ViewAsync(a, ct);
        Require(
            Player(afterFire, a).Position == Player(beforeFire, a).Position
                && Player(afterFire, a).LastSequence == shotSequence
                && Player(afterFire, a).Hp == Player(beforeFire, a).Hp,
            "Accepted miss changed position, HP or used the wrong sequence."
        );
        Require(
            Player(await ViewAsync(b, ct), b).Hp == GameNames.InitialHp,
            "Input checks damaged target."
        );
        Console.WriteLine("input: movement and shot sequence checks passed");
    }
}
