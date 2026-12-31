using System.Reflection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using ZoneWorld.Server.Configuration;
using ZoneWorld.Server.ZoneNode.Application.Node;
using ZoneWorld.Server.ZoneNode.Application.Zone;
using ZoneWorld.Server.ZoneNode.Infrastructure.ZLink.Actors;
using ZoneWorld.Server.ZoneNode.Infrastructure.ZLink.Spots;
using ZoneWorld.Shared.Contracts;

namespace Zlink.Framework.SampleRegressionTests;

public class ZoneWorldLeaveTests
{
    [Fact]
    public async Task LateLeavePreservesTheReturningPlayer()
    {
        var census = new NodePlayerCensus();
        var spot = new ZoneSpot(
            DispatchProxy.Create<IZLinkSpotContext, SpotContext>(),
            new NodeMaintenancePolicy("node"),
            census,
            null!,
            new ZoneNodeSettings("node", ""),
            NullLogger<ZoneSpot>.Instance
        );

        async Task<PlayerActor> Enter(string? from)
        {
            var actor = new PlayerActor("player", null!);
            var request = new EnterZoneReq(actor.ActorId, 75, 75, true, true, from);
            await spot.OnActorJoinAsync(actor.ActorId, ZLinkMessage.From(request), default);
            await spot.OnJoinedActorAsync(actor, default);
            return actor;
        }

        var previous = await Enter(null);
        var current = await Enter(ZoneIds.NorthEast);
        await spot.OnLeaveActorAsync(null!, default);
        await spot.OnLeaveActorAsync(new PlayerActor("missing", null!), default);
        await spot.OnLeaveActorAsync(previous, default);
        await spot.OnDisconnectActorAsync(previous, default);
        Assert.Equal(1, census.TotalPlayers);

        await spot.OnDisconnectActorAsync(current, default);
        Assert.Equal(0, census.TotalPlayers);

        var returning = new PlayerActor(current.ActorId, null!);
        returning.Restore(75, 75, spot.ZoneId, false, 0, 0);
        var rejoin = typeof(ZoneSpot).GetMethod("Rejoin", BindingFlags.Instance | BindingFlags.NonPublic);
        rejoin!.Invoke(spot, [returning]);
        await spot.OnLeaveActorAsync(current, default);
        Assert.Equal(1, census.TotalPlayers);

        await spot.OnLeaveActorAsync(returning, default);
        await spot.OnLeaveActorAsync(returning, default);
        Assert.Equal(0, census.TotalPlayers);
    }

    public class SpotContext : DispatchProxy
    {
        protected override object? Invoke(MethodInfo? method, object?[]? args) =>
            method?.Name == "get_SpotId" ? ZoneIds.SouthEast : throw new NotSupportedException();
    }
}
