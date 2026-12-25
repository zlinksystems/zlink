using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Runtime.Diagnostics;

// Names one outbound application message for its encode_error record. A sender fills it on
// every send, so it holds only values the sender already has; text is built for the record.
internal readonly record struct ZLinkOutboundMessage(
    ZLinkDispatchErrorSurface Surface,
    ZLinkDispatchMessageKind MessageKind,
    string? PacketName = null,
    string? ChannelName = null,
    string? MeshName = null,
    string? Topic = null,
    string? SpotId = null,
    string? InstanceSpotType = null,
    string? ActorId = null,
    RoutingId TargetRid = default,
    RoutingId SessionRid = default,
    string? CorrelationId = null,
    // Names the packet when the wire packet has no typed name of its own.
    Type? MessageType = null,
    IZLinkRequestTerminalTrace? Terminal = null
);

internal interface IZLinkRequestTerminalTrace
{
    // The request never reached the `sent` boundary, so it has no message-flow terminal.
    void EncodeFailed();
}

// The one place that turns an outbound application message into bytes on behalf of a sender
// and records the failure (message-flow tracing §3.1). A reply that a handler returns does
// not come through here: its failure is a handler failure.
internal static class ZLinkOutboundEncoding
{
    // `encode` must be a static lambda: this runs on every send.
    internal static TResult Encode<TState, TResult>(
        ZLinkMessageFlowTracer flow,
        in ZLinkOutboundMessage message,
        TState state,
        Func<TState, TResult> encode
    )
    {
        try
        {
            return encode(state);
        }
        catch (Exception failure) when (flow.DispatchErrorsEnabled)
        {
            message.Terminal?.EncodeFailed();
            Report(flow, message, failure);
            throw;
        }
    }

    private static void Report(
        ZLinkMessageFlowTracer flow,
        in ZLinkOutboundMessage message,
        Exception failure
    ) =>
        flow.TraceDispatchError(
            new ZLinkDispatchFailure(
                message.Surface,
                message.MessageKind,
                ZLinkDispatchErrorReason.PayloadEncodeFailed,
                ZLinkDispatchErrorAction.FailCaller,
                message.PacketName
                    ?? (
                        message.MessageType is { } type
                            ? ZLinkMessageNameResolver.ResolveFromType(type)
                            : null
                    ),
                message.ChannelName,
                message.Topic,
                message.SpotId,
                message.ActorId,
                CorrelationId: message.CorrelationId,
                Exception: failure.GetBaseException(),
                MeshName: message.MeshName,
                TargetRid: message.TargetRid.IsEmpty ? null : message.TargetRid.ToString(),
                InstanceSpotType: string.IsNullOrEmpty(message.InstanceSpotType)
                    ? null
                    : message.InstanceSpotType,
                StreamSessionId: message.SessionRid.IsEmpty ? null : message.SessionRid.ToHex()
            )
        );
}
