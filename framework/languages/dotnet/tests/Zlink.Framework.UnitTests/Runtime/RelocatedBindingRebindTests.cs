using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Identifiers;

namespace Zlink.Framework.UnitTests.Runtime;

// #866: an Actor has one binding. The one that moved with it is current from the target commit
// on, whether or not its route update (command 44) has reached the old Session owner.
public sealed class RelocatedBindingRebindTests : IAsyncLifetime
{
    private const string Handoff = "handoff";
    private const ulong ObjectGeneration = 7;
    private const ulong SourceAuthority = 11;
    private const ulong TargetAuthority = 12;
    private static readonly RoutingId SessionNode = RoutingId.From("session-node");
    private static readonly RoutingId OtherSessionNode = RoutingId.From("other-session-node");
    private static readonly RoutingId TargetNode = RoutingId.From("target-node");
    private static readonly TimeSpan TombstoneRetention = TimeSpan.FromMinutes(2);
    private readonly ActorStateLifetime _states = new();
    private readonly ControllableTimeProvider _time = new();

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync() => await _states.DisposeAsync();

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
        Assert.Equal(expected, CurrentToken(state));

        // The old Session owner still gets the update of the binding it sealed.
        Assert.True(state.TryGetCommittedRelocationSessionRoute(Handoff, out _));
        var update = state.CreateRelocationSessionRoute(Handoff);
        Assert.Equal(4UL, update.Session.BindingGeneration);
        Assert.Equal(SessionNode, update.Session.SessionOwnerNodeRid);

        if (rebind == Rebind.DuringRouteUpdate)
            Bind();
        Assert.Equal(expected, CurrentToken(state));

        state.CompleteRelocationSessionRoute(Handoff);

        Assert.Equal(expected, CurrentToken(state));
        Assert.False(state.TryGetCommittedRelocationSessionRoute(Handoff, out _));
    }

    // The route update can stay unsent when the old Session owner is gone.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Relocated_binding_does_not_return_after_the_later_bind_ends(
        bool pastTombstoneRetention
    )
    {
        var state = CreateRelocatedState();
        var rebound = BindOnTarget(state, "rebound", otherOwner: false).Replacement;
        if (pastTombstoneRetention)
            _time.Advance(TombstoneRetention + TimeSpan.FromSeconds(1));

        state.TombstoneSession(rebound);

        Assert.Null(CurrentToken(state));
        state.CompleteRelocationSessionRoute(Handoff);
        Assert.Null(CurrentToken(state));
    }

    // The Actor was on this node before, bound to "earlier", and comes back bound to "relocated".
    [Theory]
    [InlineData("earlier")]
    [InlineData("relocated")]
    public void Binding_of_an_earlier_stay_does_not_return_after_the_relocated_one_ends(
        string earlierToken
    )
    {
        var state = CreateState();
        Bind(state, OtherSessionNode, "session", earlierToken, generation: 50, authority: 9);
        Stage(state, Handoff);
        Commit(state, Handoff);
        Assert.Equal("relocated", CurrentToken(state));

        state.UnbindSession("relocated");

        Assert.Null(CurrentToken(state));
        state.CompleteRelocationSessionRoute(Handoff);
        Assert.Null(CurrentToken(state));
    }

    [Fact]
    public void Actor_that_returns_without_a_binding_has_none()
    {
        var state = CreateState();
        Bind(state, OtherSessionNode, "session", "earlier", generation: 50, authority: 9);

        Commit(state, Handoff);

        Assert.Null(CurrentToken(state));
    }

    [Fact]
    public void Close_before_the_route_completes_names_the_relocated_session()
    {
        var state = CreateState();
        Bind(state, OtherSessionNode, "session", "earlier", generation: 50, authority: 9);
        Stage(state, Handoff);
        Commit(state, Handoff);

        Assert.Equal("relocated", state.ResolveBoundSessionPush(close: true).Route?.BindingToken);
    }

    // Two Session owners can give their Sessions the same routing id.
    [Fact]
    public void Sequence_of_a_checked_frame_does_not_advance_a_binding_made_since()
    {
        var state = CreateRelocatedState();
        var accepted = CurrentToken(state)!;
        BindOnTarget(state, "rebound", otherOwner: true, sessionRid: "session");

        Assert.False(state.RecordRelocatedSessionAccepted(accepted, acceptedHighWater: 30));

        Assert.True(state.RecordRelocatedSessionAccepted("rebound", acceptedHighWater: 1));
    }

    [Fact]
    public void Repeated_commit_keeps_the_accepted_sequence()
    {
        var state = CreateRelocatedState();
        Assert.True(state.RecordRelocatedSessionAccepted("relocated", acceptedHighWater: 10));

        Commit(state, Handoff);

        Assert.False(state.RecordRelocatedSessionAccepted("relocated", acceptedHighWater: 10));
    }

    [Fact]
    public void Unsent_route_update_does_not_block_the_next_relocation_to_the_node()
    {
        var state = CreateRelocatedState();

        Stage(state, "next");
        Assert.Throws<ZLinkFrameworkException>(() => Stage(state, "conflict"));
        Commit(state, "next");

        Assert.Equal("relocated", CurrentToken(state));
        Assert.True(state.TryGetCommittedRelocationSessionRoute("next", out _));
    }

    [Fact]
    public void Bind_older_than_the_relocated_binding_is_rejected()
    {
        var state = CreateRelocatedState();

        var failure = Assert.Throws<ZLinkFrameworkException>(() =>
            Bind(state, SessionNode, "late", "late", generation: 3, TargetAuthority)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.Equal("relocated", CurrentToken(state));
    }

    // Requests, disconnects and pushes all use the bound Session.
    private static string? CurrentToken(ZLinkActorRuntimeState state)
    {
        var token = state.TryGetBoundSession(out var bound) ? bound.BindingToken : null;
        Assert.Equal(token, state.ResolveBoundSessionPush(close: false).Route?.BindingToken);
        return token;
    }

    private ZLinkActorRuntimeState CreateState() =>
        _states.Track(
            new ZLinkActorRuntimeState(
                "actor-1",
                timeProvider: _time,
                sessionBindingTombstoneRetention: TombstoneRetention
            )
        );

    private ZLinkActorRuntimeState CreateRelocatedState()
    {
        var state = CreateState();
        Stage(state, Handoff);
        Commit(state, Handoff);
        return state;
    }

    private static void Stage(ZLinkActorRuntimeState state, string handoff) =>
        state.StageRelocationSessionRoute(
            handoff,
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

    private static void Commit(ZLinkActorRuntimeState state, string handoff) =>
        state.MarkRelocationSessionAuthorityCommitted(
            handoff,
            new ZLinkBackendActorRef(TargetNode, "actor-1", ObjectGeneration),
            TargetAuthority,
            ZLinkMeshName.FromBoundary("play", "targetMeshName"),
            targetNodeGeneration: 5,
            targetOwnerLeaseGeneration: 9
        );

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
}
