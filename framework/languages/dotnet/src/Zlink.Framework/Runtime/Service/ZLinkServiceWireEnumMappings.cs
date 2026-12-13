using System.Collections.Frozen;
using Zlink.Framework.Runtime.Locations;
using Legacy = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    private static readonly WireEnumMap<
        Pb.RelocationPhase,
        Legacy.RelocationPhase
    > PersistedRelocationPhases = new(
        (Pb.RelocationPhase.Preparing, Legacy.RelocationPhase.Preparing),
        (Pb.RelocationPhase.Captured, Legacy.RelocationPhase.Captured),
        (Pb.RelocationPhase.Prepared, Legacy.RelocationPhase.Prepared),
        (Pb.RelocationPhase.Committed, Legacy.RelocationPhase.Committed),
        (Pb.RelocationPhase.Activating, Legacy.RelocationPhase.Activating),
        (Pb.RelocationPhase.Activated, Legacy.RelocationPhase.Activated),
        (Pb.RelocationPhase.Cleaning, Legacy.RelocationPhase.Cleaning),
        (Pb.RelocationPhase.Completed, Legacy.RelocationPhase.Completed),
        (Pb.RelocationPhase.Aborted, Legacy.RelocationPhase.Aborted)
    );

    internal static byte ToPersistedRelocationPhase(Pb.RelocationPhase phase) =>
        (byte)PersistedRelocationPhases.ToWire(phase);

    internal static Pb.RelocationPhase FromPersistedRelocationPhase(byte phase) =>
        PersistedRelocationPhases.FromWire((Legacy.RelocationPhase)phase);

    private static readonly WireEnumMap<RequestResult, Pb.RequestTerminalResult> RequestResults =
        new(
            (RequestResult.Ok, Pb.RequestTerminalResult.Ok),
            (RequestResult.TimedOut, Pb.RequestTerminalResult.TimedOut),
            (RequestResult.NotFound, Pb.RequestTerminalResult.NotFound),
            (RequestResult.Terminated, Pb.RequestTerminalResult.Terminated),
            (RequestResult.ProtocolError, Pb.RequestTerminalResult.ProtocolError),
            (RequestResult.InternalError, Pb.RequestTerminalResult.InternalError),
            (RequestResult.Rejected, Pb.RequestTerminalResult.Rejected),
            (RequestResult.Conflict, Pb.RequestTerminalResult.Conflict),
            (RequestResult.Busy, Pb.RequestTerminalResult.Busy),
            (RequestResult.NotConnected, Pb.RequestTerminalResult.NotConnected),
            (RequestResult.InvalidArgument, Pb.RequestTerminalResult.InvalidArgument),
            (RequestResult.InvalidState, Pb.RequestTerminalResult.InvalidState),
            (RequestResult.NotSupported, Pb.RequestTerminalResult.NotSupported),
            (RequestResult.Backpressured, Pb.RequestTerminalResult.Backpressured)
        );

    private static readonly WireEnumMap<
        ZLinkFrameworkRuntimeState,
        Pb.RuntimeState
    > AdmissionStates = new(
        (ZLinkFrameworkRuntimeState.Preparing, Pb.RuntimeState.Preparing),
        (ZLinkFrameworkRuntimeState.Serving, Pb.RuntimeState.Serving),
        (ZLinkFrameworkRuntimeState.Draining, Pb.RuntimeState.Draining),
        (ZLinkFrameworkRuntimeState.Stopped, Pb.RuntimeState.Stopped),
        (ZLinkFrameworkRuntimeState.Error, Pb.RuntimeState.Error)
    );

    private static readonly WireEnumMap<ZLinkMeshNodeObjectRole, Pb.ObjectRole> AdmissionRoles =
        new(
            (ZLinkMeshNodeObjectRole.None, Pb.ObjectRole.None),
            (ZLinkMeshNodeObjectRole.Client, Pb.ObjectRole.Client),
            (ZLinkMeshNodeObjectRole.Server, Pb.ObjectRole.Server)
        );

    private static readonly WireEnumMap<ZLinkRelocationRole, Pb.RelocationRole> RelocationRoles =
        new(
            (ZLinkRelocationRole.Source, Pb.RelocationRole.Source),
            (ZLinkRelocationRole.Target, Pb.RelocationRole.Target),
            (ZLinkRelocationRole.Coordinator, Pb.RelocationRole.Coordinator)
        );

    private static readonly WireEnumMap<
        ZLinkRelocationReplyCompletionState,
        Pb.ReplyRelayAckStatus
    > RelayAcknowledgements = new(
        (
            ZLinkRelocationReplyCompletionState.TerminalReceived,
            Pb.ReplyRelayAckStatus.TerminalReceived
        ),
        (
            ZLinkRelocationReplyCompletionState.AlreadyTerminal,
            Pb.ReplyRelayAckStatus.AlreadyTerminal
        )
    );

    private static readonly WireEnumMap<
        UserSpotCreateResult,
        Pb.UserSpotCreateResult
    > SpotCreationResults = new(
        (UserSpotCreateResult.Existing, Pb.UserSpotCreateResult.Existing),
        (UserSpotCreateResult.Created, Pb.UserSpotCreateResult.Created),
        (UserSpotCreateResult.Rejected, Pb.UserSpotCreateResult.Rejected)
    );

    private static readonly WireEnumMap<
        ZLinkTimerOverrunPolicy,
        Pb.TimerOverrunPolicyKind
    > TimerOverrunPolicies = new(
        (ZLinkTimerOverrunPolicy.SkipLateTicks, Pb.TimerOverrunPolicyKind.SkipLateTicks),
        (ZLinkTimerOverrunPolicy.CatchUpBounded, Pb.TimerOverrunPolicyKind.CatchUpBounded),
        (ZLinkTimerOverrunPolicy.DelayNextTick, Pb.TimerOverrunPolicyKind.DelayNextTick)
    );

    internal static Pb.RequestTerminalResult ToWireRequestResult(RequestResult result) =>
        RequestResults.ToWire(result);

    internal static RequestResult FromWireRequestResult(Pb.RequestTerminalResult result) =>
        RequestResults.FromWire(result);

    internal static Pb.TimerOverrunPolicyKind ToWireTimerOverrunPolicy(
        ZLinkTimerOverrunPolicy policy
    ) => TimerOverrunPolicies.ToWire(policy);

    internal static ZLinkTimerOverrunPolicy FromWireTimerOverrunPolicy(
        Pb.TimerOverrunPolicyKind policy
    ) => TimerOverrunPolicies.FromWire(policy);

    private sealed class WireEnumMap<TDomain, TWire>(params (TDomain Domain, TWire Wire)[] values)
        where TDomain : struct
        where TWire : struct, Enum
    {
        private readonly FrozenDictionary<TDomain, TWire> _toWire = values.ToFrozenDictionary(
            pair => pair.Domain,
            pair => pair.Wire
        );
        private readonly FrozenDictionary<TWire, TDomain> _fromWire = values.ToFrozenDictionary(
            pair => pair.Wire,
            pair => pair.Domain
        );

        internal TWire ToWire(TDomain value) => _toWire.GetValueOrDefault(value);

        internal TDomain FromWire(TWire value) => _fromWire[value];
    }
}
