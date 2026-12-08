// SPDX-License-Identifier: LicenseRef-Zlink
using System.Text.Json.Nodes;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;

namespace Zlink.NetworkSync.Tests;

public sealed class ReconnectLifecycleTests
{
    [Fact]
    public async Task ReconnectResetsSessionStateAndRestartsActionIdsFromSnapshot()
    {
        var (connector, transport) = TestConnector.Create();
        ulong now = 0;
        using var client = new NetworkSyncClient<int, int, int>(() => now);
        client.Attach(connector, "match-1");
        await transport.ChangeConnectionState(
            ZlinkStreamConnectionState.Connecting,
            ZlinkStreamConnectionState.Connected
        );

        await client.Update();
        now = 1_000;
        await transport.Receive("NetworkSyncPongV1", Pong(5, 0, 0));
        await transport.Receive("NetworkSyncSnapshotV1", Snapshot(5, 2));
        await transport.Receive("NetworkSyncSnapshotV1", Snapshot(6, 2));
        Assert.True(client.TryGetInterpolation(out _));
        Assert.True(await client.SendInputAsync(1, [10]));
        Assert.Equal(3UL, SentActionId(transport));

        await transport.ChangeConnectionState(
            ZlinkStreamConnectionState.Connected,
            ZlinkStreamConnectionState.Reconnecting
        );
        await transport.ChangeConnectionState(
            ZlinkStreamConnectionState.Reconnecting,
            ZlinkStreamConnectionState.Connected
        );

        Assert.False(await client.SendInputAsync(2, [11]));
        Assert.False(client.TryGetInterpolation(out _));

        now = 2_000;
        await client.Update();
        now += 10;
        await transport.Receive("NetworkSyncPongV1", Pong(7, 1, 2_000));
        await transport.Receive("NetworkSyncSnapshotV1", Snapshot(7, 40));
        await transport.Receive("NetworkSyncSnapshotV1", Snapshot(8, 40));
        Assert.True(client.TryGetInterpolation(out _));
        Assert.True(await client.SendInputAsync(3, [12]));
        Assert.Equal(41UL, SentActionId(transport));
    }

    private static ulong SentActionId(TestConnector transport)
    {
        var payload = transport.Sent.Last(item => item.Name == "NetworkSyncActionsV1").Payload;
        return ulong.Parse(payload.FromJson<JsonNode>()!["actions"]![0]!["action_id"]!.GetValue<string>());
    }

    private static string Pong(ulong tick, ulong probeId, ulong t1) =>
        $$"""{"anchor":{"match_id":"match-1","epoch":"1","tick":"{{tick}}","tick_us":"10000","since_tick_us":"0"},"probe_id":"{{probeId}}","t1_us":"{{t1}}","hold_us":"5"}""";

    private static string Snapshot(ulong tick, ulong lastActionId) =>
        $$"""{"anchor":{"match_id":"match-1","epoch":"1","tick":"{{tick}}","tick_us":"10000","since_tick_us":"0"},"state":{{tick}},"last_action_id":"{{lastActionId}}","last_applied_input_tick":null,"used_fallback_input":false,"input_feedback":null}""";
}
