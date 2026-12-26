using Xunit;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class MeshRouterShutdownLingerTests
{
    [Theory]
    [InlineData(-500, 0)]
    [InlineData(0, 0)]
    [InlineData(1, 1)]
    [InlineData(250, 250)]
    [InlineData(1000, 1000)]
    [InlineData(5000, 1000)]
    public void Compute_shutdown_linger_clamps_remaining_deadline_to_one_second(
        int remainingMs,
        int expectedMs
    )
    {
        var actual = ZLinkManagedMeshNode.ComputeShutdownLinger(
            TimeSpan.FromMilliseconds(remainingMs)
        );
        Assert.Equal(TimeSpan.FromMilliseconds(expectedMs), actual);
    }

    [Fact]
    public void Compute_shutdown_linger_treats_sub_millisecond_remaining_as_zero()
    {
        var subMillisecond = TimeSpan.FromTicks(TimeSpan.TicksPerMillisecond - 1);
        Assert.Equal(TimeSpan.Zero, ZLinkManagedMeshNode.ComputeShutdownLinger(subMillisecond));
    }

    [Fact]
    public async Task Normal_run_sets_mesh_router_linger_to_zero()
    {
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var node = new ZLinkManagedMeshNode(context, "linger-mesh");
        node.SetRoutingId(Systems.Zlink.RoutingId.From("linger-node"));
        node.SetBind("tcp://127.0.0.1:0");
        node.Start();

        Assert.NotNull(node._socket);
        Assert.Equal(TimeSpan.Zero, node._socket!.Options.Linger);
    }

    [Fact]
    public void Drain_admission_shutdown_started_token_cancels_on_claim_and_resets()
    {
        var gate = new ZLinkDrainAdmissionGate();
        var initial = gate.ShutdownStartedToken;
        Assert.False(initial.IsCancellationRequested);
        Assert.False(gate.IsSealedForShutdown);

        gate.ClaimShutdown();
        Assert.True(gate.IsSealedForShutdown);
        Assert.True(initial.IsCancellationRequested);
        Assert.True(gate.ShutdownStartedToken.IsCancellationRequested);

        gate.Reset();
        var next = gate.ShutdownStartedToken;
        Assert.False(gate.IsSealedForShutdown);
        Assert.False(next.IsCancellationRequested);
        Assert.True(initial.IsCancellationRequested);
    }
}
