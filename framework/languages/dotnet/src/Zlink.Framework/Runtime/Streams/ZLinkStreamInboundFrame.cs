using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Streams;

internal readonly record struct ZLinkStreamUnreliableMetadata(byte Channel, ushort BindingGeneration)
{
    // The UDP field carries the low 16 bits. Slots are never reused within a session.
    internal static ushort WireGeneration(ulong bindingGeneration) =>
        unchecked((ushort)bindingGeneration);
}

internal sealed class ZLinkStreamInboundFrame(
    Message header,
    Message payload,
    ZLinkStreamUnreliableMetadata? unreliable = null
) : IDisposable
{
    internal ZLinkStreamUnreliableMetadata? Unreliable { get; } = unreliable;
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
