using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Identifiers;

namespace Zlink.Framework.UnitTests.Runtime;

// #866: a Session can bind an Actor on its new node before the relocation has completed the
// route of the binding that moved with it. The later binding is the current one everywhere.
public sealed class RelocatedBindingRebindTests
{
    private const string Handoff = "handoff";
    private const ulong ObjectGeneration = 7;
    private const ulong SourceAuthority = 11;
    private const ulong TargetAuthority = 12;
    private static readonly RoutingId SessionNode = RoutingId.From("session-node");
    private static readonly RoutingId OtherSessionNode = RoutingId.From("other-session-node");
    private static readonly RoutingId TargetNode = RoutingId.From("target-node");

    public enum Rebind
    {
        None,
        BeforeRouteUpdate,
        DuringRouteUpdate,
    }

    // Another Session owner counts its binding generations on its own, so its first is 1.
    [Theory]
    [InlineData(Rebind.None, false)]
    [InlineData(Rebind.BeforeRouteUpdate, false)]
    [InlineData(Rebind.DuringRouteUpdate, false)]
    [InlineData(Rebind.BeforeRouteUpdate, true)]
    [InlineData(Rebind.DuringRouteUpdate, true)]
    public void Current_binding_is_the_latest_bind_before_and_after_the_route_completes(
        Rebind rebind,
        bool otherOwner
    )
    {
        var state = CreateRelocatedState();
        var expected = "relocated";
        void Bind()
        {
            var transition = BindOnTarget(state, "rebound", otherOwner);
            Assert.True(transition.Changed);
            // The caller tells the previous Session owner, as for any other replaced binding.
            Assert.Equal("relocated", transition.Previous?.BindingToken);
            Assert.Equal(TargetAuthority, transition.Previous?.AuthorityOwnerGeneration);
            expected = "rebound";
        }

        if (rebind == Rebind.BeforeRouteUpdate)
            Bind();
        AssertCurrent(state, expected);

        // The old Session owner still gets the update of the binding it sealed.
        Assert.True(state.TryGetCommittedRelocationSessionRoute(Handoff, out _));
        var update = state.CreateRelocationSessionRoute(Handoff);
        Assert.Equal(4UL, update.Session.BindingGeneration);
        Assert.Equal(SessionNode, update.Session.SessionOwnerNodeRid);

        if (rebind == Rebind.DuringRouteUpdate)
            Bind();
        AssertCurrent(state, expected);

        state.CompleteRelocationSessionRoute(Handoff);

        AssertCurrent(state, expected);
        Assert.True(state.TryGetBoundSession(out var completed));
        Assert.Equal(expected, completed.BindingToken);
        Assert.False(state.TryGetCommittedRelocationSessionRoute(Handoff, out _));
    }

    [Fact]
    public void Frames_of_the_later_bind_do_not_use_the_relocated_sequence()
    {
        var state = CreateRelocatedState();
        // Two Session owners can give their Sessions the same routing id.
        BindOnTarget(state, "rebound", otherOwner: true, sessionRid: "session");

        Assert.True(
            state.RecordRelocatedSessionAccepted(RoutingId.From("session"), acceptedHighWater: 1)
        );
        state.RecordRelocatedSessionAccepted(RoutingId.From("session"));

        Assert.True(state.TryGetBoundSessionForInbound(out var current));
        Assert.Equal(2UL, current.AcceptedHighWater);
        Assert.True(state.TryGetCommittedRelocationSessionRoute(Handoff, out var pending));
        Assert.Equal(9UL, pending.Route.AcceptedHighWater);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Relocated_binding_does_not_return_after_the_later_bind_ends(bool otherOwner)
    {
        var state = CreateRelocatedState();
        BindOnTarget(state, "rebound", otherOwner);

        state.UnbindSession("rebound");
        AssertNoBinding(state);

        state.CompleteRelocationSessionRoute(Handoff);
        AssertNoBinding(state);
    }

    [Fact]
    public void Relocated_binding_does_not_return_after_its_own_tombstone()
    {
        var state = CreateRelocatedState();
        Assert.True(state.TryGetBoundSessionForInbound(out var relocated));

        state.TombstoneSession(relocated);
        AssertNoBinding(state);

        state.CompleteRelocationSessionRoute(Handoff);
        AssertNoBinding(state);
    }

    [Fact]
    public void Relocated_binding_replaces_one_left_from_an_earlier_stay_on_the_node()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        Bind(state, OtherSessionNode, "session", "earlier", generation: 50, authority: 9);
        Stage(state);
        AssertCurrent(state, "relocated");

        state.CompleteRelocationSessionRoute(Handoff);

        AssertCurrent(state, "relocated");
    }

    [Fact]
    public void Bind_older_than_the_relocated_binding_is_rejected()
    {
        var state = CreateRelocatedState();

        var failure = Assert.Throws<ZLinkFrameworkException>(() =>
            Bind(state, SessionNode, "late", "late", generation: 3, TargetAuthority)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        AssertCurrent(state, "relocated");
    }

    private static ZLinkActorRuntimeState CreateRelocatedState()
    {
        var state = new ZLinkActorRuntimeState("actor-1");
        Stage(state);
        return state;
    }

    private static void Stage(ZLinkActorRuntimeState state)
    {
        state.StageRelocationSessionRoute(
            Handoff,
            new ZLinkRemoteActorBoundSessionRoute(
                SessionNode,
                RoutingId.From("session"),
                "relocated",
                BindingGeneration: 4,
                ObjectGeneration,
                SourceAuthority,
                MeshName: "play",
                TargetNodeGeneration: 4,
                OwnerLeaseGeneration: 8,
                SessionOwnerNodeGeneration: 3,
                AcceptedHighWater: 9,
                SessionOwnerId: "session-owner",
                SessionOwnerLeaseGeneration: 2
            ),
            ZLinkSessionRelocationContext.Create(
                Guid.NewGuid(),
                "source-owner",
                ownerLeaseGeneration: 8,
                RoutingId.From("source-node"),
                sourceNodeGeneration: 4,
                "store-version"
            )
        );
        state.MarkRelocationSessionAuthorityCommitted(
            Handoff,
            new ZLinkBackendActorRef(TargetNode, "actor-1", ObjectGeneration),
            TargetAuthority,
            ZLinkMeshName.FromBoundary("play", "targetMeshName"),
            targetNodeGeneration: 5,
            targetOwnerLeaseGeneration: 9
        );
    }

    private static ZLinkActorSessionBindingTransition BindOnTarget(
        ZLinkActorRuntimeState state,
        string token,
        bool otherOwner,
        string sessionRid = "new-session"
    ) =>
        Bind(
            state,
            otherOwner ? OtherSessionNode : SessionNode,
            sessionRid,
            token,
            otherOwner ? 1UL : 5UL,
            TargetAuthority
        );

    private static ZLinkActorSessionBindingTransition Bind(
        ZLinkActorRuntimeState state,
        RoutingId owner,
        string sessionRid,
        string token,
        ulong generation,
        ulong authority
    ) =>
        state.ReplaceSessionBinding(
            owner,
            RoutingId.From(sessionRid),
            token,
            generation,
            ObjectGeneration,
            authority,
            ZLinkMeshName.FromBoundary("play", "meshName"),
            targetNodeGeneration: 5,
            ownerLeaseGeneration: 9,
            sessionOwnerNodeGeneration: 3,
            acceptedHighWater: 0
        );

    // Inbound frames, disconnects and duplicate binds compare with the first, pushes go to the second.
    private static void AssertCurrent(ZLinkActorRuntimeState state, string token)
    {
        Assert.True(state.TryGetBoundSessionForInbound(out var inbound));
        Assert.Equal(token, inbound.BindingToken);
        Assert.True(state.TryGetBoundSessionForOutbound(out var outbound));
        Assert.Equal(inbound, outbound);
    }

    private static void AssertNoBinding(ZLinkActorRuntimeState state)
    {
        Assert.False(state.TryGetBoundSessionForInbound(out _));
        Assert.False(state.TryGetBoundSessionForOutbound(out _));
        Assert.False(state.TryGetBoundSession(out _));
    }
}
