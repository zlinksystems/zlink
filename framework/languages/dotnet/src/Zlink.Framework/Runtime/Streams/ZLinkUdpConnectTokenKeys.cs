namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkUdpConnectTokenKeys
{
    internal const int TokenSize = 2048;
    private const int KeySize = 32;
    private readonly byte[] _current;
    private readonly byte[]? _previous;

    internal ZLinkUdpConnectTokenKeys(ReadOnlySpan<byte> current, byte[]? previous = null)
    {
        if (current.Length != KeySize)
        {
            throw new ArgumentException("A connect token key must be 32 bytes.", nameof(current));
        }

        if (previous is not null && previous.Length != KeySize)
        {
            throw new ArgumentException("A connect token key must be 32 bytes.", nameof(previous));
        }

        _current = current.ToArray();
        _previous = previous?.ToArray();
    }

    internal delegate bool VerifyWithKey(ReadOnlySpan<byte> key);

    internal ReadOnlySpan<byte> IssuanceKey => _current;

    internal bool Verify(VerifyWithKey verify) =>
        verify(_current) || (_previous is not null && verify(_previous));

    public override string ToString() => nameof(ZLinkUdpConnectTokenKeys);
}
