using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkPublishCall(
    ZLinkFrameworkRuntime runtime,
    ZLinkFrameworkRegistration registration,
    string channelName,
    string topic,
    object? message
) : IZLinkFanoutPublishCall
{
    private ZLinkCallSubmissionGate _submission = new("Fanout publish");

    public ValueTask Async(CancellationToken cancellationToken = default)
    {
        using var operation = runtime.EnterOperation();
        _submission.Claim();
        using var flow = ZLinkFlowContext.EnterCurrentOrCreate(
            ZLinkFlowOrigin.Application,
            runtime.Flow.CaptureEnabled
        );
        cancellationToken.ThrowIfCancellationRequested();
        var (publisher, envelopedMsg) = Build();
        try
        {
            // Binding publish defaults to an immediate attempt; the Framework
            // contract explicitly selects Core's send-timeout admission path.
            publisher.Publish(topic).Messages(envelopedMsg).Flags(SendFlags.None).Submit();
        }
        catch (ZlinkSubmitException failure)
        {
            throw ZLinkSubmitFailureMapper.CreateFanoutException(failure);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(envelopedMsg);
        }

        return ValueTask.CompletedTask;
    }

    private (IPubSocket Publisher, IReadOnlyList<Message> Message) Build()
    {
        var bundle = runtime.GetPublisherBundle(channelName);
        var publisher = (IPubSocket)bundle.Socket;
        var header = ZLinkClientCallCodec.CreateEnvelope(
            runtime.Registration.TimeProvider,
            ZLinkMessageKind.Publish,
            channelName,
            ZLinkMessageNameResolver.ResolveFromMessage(message),
            topic: topic,
            source: channelName,
            includeDeadline: false
        );
        var envelopedMsg = ZLinkOutboundEncoding.Encode(
            runtime.Flow,
            new ZLinkOutboundMessage(
                ZLinkDispatchErrorSurface.ClassicFanout,
                ZLinkDispatchMessageKind.Publish,
                header.MessageName,
                channelName,
                Topic: topic
            ),
            (header, message, registration.Codecs),
            static state =>
                ZLinkEnvelopeCodec.EncodeParts(
                    state.header,
                    state.message,
                    state.message?.GetType(),
                    state.Codecs
                )
        );
        return (publisher, envelopedMsg);
    }
}
