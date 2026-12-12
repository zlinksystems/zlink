using System.Collections.Frozen;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    private static readonly WireEnumMap<RequestResult, Pb.RequestTerminalResult> RequestResults = new(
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

    // The byte values belong to the runtime admission and relocation projections.
    private static readonly WireEnumMap<byte, Pb.RuntimeState> AdmissionStates = new(
        (0, Pb.RuntimeState.Preparing),
        (1, Pb.RuntimeState.Serving),
        (2, Pb.RuntimeState.Draining),
        (3, Pb.RuntimeState.Stopped),
        (4, Pb.RuntimeState.Error)
    );

    private static readonly WireEnumMap<ZLinkMeshNodeObjectRole, Pb.ObjectRole> AdmissionRoles = new(
        (ZLinkMeshNodeObjectRole.None, Pb.ObjectRole.None),
        (ZLinkMeshNodeObjectRole.Client, Pb.ObjectRole.Client),
        (ZLinkMeshNodeObjectRole.Server, Pb.ObjectRole.Server)
    );

    private static readonly WireEnumMap<byte, Pb.RelocationRole> RelocationRoles = new(
        (1, Pb.RelocationRole.Source),
        (2, Pb.RelocationRole.Target),
        (3, Pb.RelocationRole.Coordinator)
    );

    private static readonly WireEnumMap<ZLinkRelocationReplyCompletionState, Pb.ReplyRelayAckStatus> RelayAcknowledgements = new(
        (ZLinkRelocationReplyCompletionState.TerminalReceived, Pb.ReplyRelayAckStatus.TerminalReceived),
        (ZLinkRelocationReplyCompletionState.AlreadyTerminal, Pb.ReplyRelayAckStatus.AlreadyTerminal)
    );

    private static readonly WireEnumMap<UserSpotCreateResult, Pb.UserSpotCreateResult> SpotCreationResults = new(
        (UserSpotCreateResult.Existing, Pb.UserSpotCreateResult.Existing),
        (UserSpotCreateResult.Created, Pb.UserSpotCreateResult.Created),
        (UserSpotCreateResult.Rejected, Pb.UserSpotCreateResult.Rejected)
    );

    private static readonly WireEnumMap<ZLinkTimerOverrunPolicy, Pb.TimerOverrunPolicyKind> TimerOverrunPolicies = new(
        (ZLinkTimerOverrunPolicy.SkipLateTicks, Pb.TimerOverrunPolicyKind.SkipLateTicks),
        (ZLinkTimerOverrunPolicy.CatchUpBounded, Pb.TimerOverrunPolicyKind.CatchUpBounded),
        (ZLinkTimerOverrunPolicy.DelayNextTick, Pb.TimerOverrunPolicyKind.DelayNextTick)
    );

    internal static Pb.RequestTerminalResult ToWireRequestResult(RequestResult result) =>
        RequestResults.ToWire(result);

    internal static RequestResult FromWireRequestResult(Pb.RequestTerminalResult result) =>
        RequestResults.FromWire(result);

    internal static Pb.TimerOverrunPolicyKind ToWireTimerOverrunPolicy(ZLinkTimerOverrunPolicy policy) =>
        TimerOverrunPolicies.ToWire(policy);

    internal static ZLinkTimerOverrunPolicy FromWireTimerOverrunPolicy(Pb.TimerOverrunPolicyKind policy) =>
        TimerOverrunPolicies.FromWire(policy);

    private sealed class WireEnumMap<TDomain, TWire>(params (TDomain Domain, TWire Wire)[] values)
        where TDomain : struct
        where TWire : struct, Enum
    {
        private readonly FrozenDictionary<TDomain, TWire> _toWire =
            values.ToFrozenDictionary(pair => pair.Domain, pair => pair.Wire);
        private readonly FrozenDictionary<TWire, TDomain> _fromWire =
            values.ToFrozenDictionary(pair => pair.Wire, pair => pair.Domain);

        internal TWire ToWire(TDomain value) => _toWire.GetValueOrDefault(value);
        internal TDomain FromWire(TWire value) => _fromWire[value];
    }
}
