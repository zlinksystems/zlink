using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;

namespace Zlink.NetworkSync.Interop;

public sealed class UnreliableDeliveryTests
{
    [Fact]
    public async Task DroppedHeldInputStillAppliesActionAndReorderedStateDoesNotRegress()
    {
        var match = new VirtualMatch(20, new NetworkProfile("deterministic", 1, 1, 0, 0));
        await match.StartAsync();
        var peer = await match.JoinAsync("actor");
        peer.UnreliableDelays = (name, payload) => name switch
        {
            NetworkSyncPackets.Input => payload.FromJson<NetworkSyncInputV1<int>>().TargetTick switch
            {
                5 => [],
                6 => [25_000],
                7 => [1, 2],
                _ => [1],
            },
            NetworkSyncPackets.Snapshot => payload.FromJson<NetworkSyncSnapshotV1<int>>().Anchor.Tick switch
            {
                2 => [70_000],
                3 => [1, 2],
                _ => [1],
            },
            _ => throw new InvalidOperationException($"Unexpected packet on an unreliable channel: {name}"),
        };

        var connector = peer.Connector();
        using var client = new NetworkSyncClient<int, int, int>(() => match.Now);
        client.Attach(connector, MatchSettings.MatchId);
        await client.Update();
        for (var tick = 1UL; tick <= 3; tick++)
            await match.TickAsync(match.TickDeadline(tick));
        await match.AdvanceAsync(150_002);

        client.Fire(7);
        await client.Advance(TimeSpan.Zero, 9);
        Assert.Equal(5UL, peer.LastInput!.TargetTick);
        Assert.Equal(0, peer.LastInput.EmptyActions.GetArrayLength());
        var actions = Assert.IsType<NetworkSyncActionsV1<int>>(peer.LastActions);
        Assert.Equal(5UL, actions.TargetTick);
        // Duplicate delivery keeps the same action ID.
        peer.Send(NetworkSyncPackets.Actions, actions.ToJson());

        foreach (var target in new[] { 6UL, 7UL })
        {
            var input = new NetworkSyncInputV1<int>
            {
                MatchId = MatchSettings.MatchId, Epoch = 1, TargetTick = target,
                T1Us = target, LastSnapshotTick = 3, Input = (int)target,
            };
            await connector.Send(input).PacketName(NetworkSyncPackets.Input).Unreliable(0).Async();
        }

        await match.AdvanceAsync(180_000);
        Assert.Equal(new[] { 1UL, 3UL, 3UL, 2UL }, peer.Snapshots.Select(row => row.Anchor.Tick));
        Assert.True(client.TryGetInterpolation(out var rendered));
        Assert.Equal(3UL, rendered.ToTick);

        for (var tick = 4UL; tick <= 7; tick++)
            await match.TickAsync(match.TickDeadline(tick));
        await match.AdvanceAsync(350_001);
        var applied = peer.Snapshots.Where(row => row.Anchor.Tick >= 5).ToArray();
        Assert.Equal(new ulong?[] { null, 6, 7 }, applied.Select(row => row.LastAppliedInputTick));
        Assert.True(applied[0].UsedFallbackInput);
        Assert.All(applied, row => Assert.Equal(7, row.State));
        Assert.All(applied, row => Assert.Equal(0UL, row.LastActionId));
    }
}
