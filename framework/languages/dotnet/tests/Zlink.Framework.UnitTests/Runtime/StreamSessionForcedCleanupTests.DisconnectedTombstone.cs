// SPDX-License-Identifier: Elastic-2.0

namespace Zlink.Framework.UnitTests;

public sealed partial class StreamSessionForcedCleanupTests
{
    [Fact]
    public async Task Late_packet_after_disconnect_does_not_create_session_and_same_rid_can_reconnect()
    {
        await using var fixture = new PacketOrderFixture();
        var disconnected = RoutingId.From("packet-order-disconnected");
        var barrier = RoutingId.From("packet-order-disconnect-barrier");
        await fixture.ConnectAsync(barrier);

        await using (await fixture.HoldIngressAsync("packet-order-disconnect-blocker"))
        {
            await fixture.AdmitAsync(disconnected, "late");
            fixture.EmitDisconnected(disconnected);
            await fixture.ConnectAsync(RoutingId.From("packet-order-disconnect-control-barrier"));
            await fixture.AdmitAsync(barrier, "barrier");
        }

        Assert.Equal(new[] { "barrier" }, await fixture.ReceiveAsync(1));
        Assert.Equal(0, fixture.CreatedCount(disconnected));

        await fixture.ConnectAsync(disconnected);
        Assert.Equal(1, fixture.CreatedCount(disconnected));
    }
}
