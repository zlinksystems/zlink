using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Streams;

/// <param name="FromUnreliableKind">
///     True when the metadata came from an <c>Unreliable</c> (kind 6) header rather than the Core
///     UDP prefix. The session rejects such a packet on a UDP connection (stream-connector §5.1).
/// </param>
internal readonly record struct ZLinkStreamUnreliableMetadata(
    byte Channel,
    ushort BindingGeneration,
    bool FromUnreliableKind = false
);

internal sealed class ZLinkStreamInboundFrame(
    Message header,
    Message payload,
    ZLinkStreamUnreliableMetadata? unreliable = null
) : IDisposable
{
    internal ZlinkStreamHeader Decoded { get; set; } = default!;
    internal ZLinkStreamInboundFrame? Next { get; set; }
    internal ZLinkStreamUnreliableMetadata? Unreliable { get; set; } = unreliable;
    internal Message? Header { get; private set; } = header;
    internal Message? Payload { get; private set; } = payload;

    internal ZLinkApplicationJobQueueLease? ApplicationJobAdmission { get; set; }

    internal void Detach()
    {
        Header = null;
        Payload = null;
        ApplicationJobAdmission = null;
    }

    public void Dispose()
    {
        Header?.Dispose();
        Payload?.Dispose();
        Header = null;
        Payload = null;
        ApplicationJobAdmission?.Dispose();
        ApplicationJobAdmission = null;
    }
}
