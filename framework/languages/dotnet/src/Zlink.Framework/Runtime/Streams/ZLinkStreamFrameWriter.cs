namespace Zlink.Framework.Runtime.Streams;

internal static class ZLinkStreamFrameWriter
{
    public static async ValueTask WriteAsync(
        Func<Message, CancellationToken, Task> submit,
        ZlinkStreamHeader header,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken
    )
    {
        var frame = ZLinkStreamFrameCodec.Encode(
            ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
            payload.Span
        );
        var payloadMessage = Message.From(frame);
        await submit(payloadMessage, cancellationToken).ConfigureAwait(false);
    }

    public static ValueTask WriteAsync(
        IZLinkStream stream,
        ZlinkStreamHeader header,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken
    )
    {
        return WriteAsync(
            (message, token) => ZLinkSessionStreamTransport.SubmitAsync(stream, message, token),
            header,
            payload,
            cancellationToken
        );
    }

    public static void Write(
        IZLinkStream stream,
        ZlinkStreamHeader header,
        ReadOnlyMemory<byte> payload,
        string failureMessage
    )
    {
        Write(stream, header, payload.Span, failureMessage);
    }

    public static void Write(
        IZLinkStream stream,
        ZlinkStreamHeader header,
        ReadOnlySpan<byte> payload,
        string failureMessage
    )
    {
        var frame = ZLinkStreamFrameCodec.Encode(
            ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
            payload
        );
        var message = Message.From(frame);
        if (stream is ZLinkManagedStream managedStream)
        {
            var operationName = string.IsNullOrEmpty(header.Name)
                ? "stream-control"
                : $"stream-control:{header.Name}";
            managedStream.WriteControlRaw(message, operationName);
            return;
        }

        try
        {
            if (!stream.Write(ZLinkMessage.From(message.ToArray())))
                throw new InvalidOperationException(failureMessage);
        }
        finally
        {
            message.Dispose();
        }
    }
}
