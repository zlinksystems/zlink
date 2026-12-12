using System.Collections.Frozen;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    private static readonly FrozenDictionary<RequestResult, Pb.RequestTerminalResult> WireRequestResults;
    private static readonly FrozenDictionary<Pb.RequestTerminalResult, RequestResult> BindingRequestResults;

    static ZLinkServiceWireCodec()
    {
        (RequestResult Binding, Pb.RequestTerminalResult Wire)[] results =
        [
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
            (RequestResult.Backpressured, Pb.RequestTerminalResult.Backpressured),
        ];

        WireRequestResults = results.ToFrozenDictionary(pair => pair.Binding, pair => pair.Wire);
        BindingRequestResults = results.ToFrozenDictionary(pair => pair.Wire, pair => pair.Binding);
    }

    internal static Pb.RequestTerminalResult ToWireRequestResult(RequestResult result) =>
        WireRequestResults.GetValueOrDefault(result);

    internal static RequestResult FromWireRequestResult(Pb.RequestTerminalResult result) =>
        BindingRequestResults[result];
}
