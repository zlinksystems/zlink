using System.Buffers;

namespace Zlink.Framework.Codecs.MessagePack;

/// <summary>
///     The buffer one serialization writes to. Application code that runs inside the
///     serialization can start another one on the same thread, so the per-thread writer is
///     taken out of its field while it is lent and a nested call gets its own.
/// </summary>
internal sealed class ZLinkMessagePackBufferWriter : IBufferWriter<byte>, IDisposable
{
    private const int RetainedCapacity = 64 * 1024;

    [ThreadStatic]
    private static ZLinkMessagePackBufferWriter? _scratch;

    private byte[] _buffer = [];
    private int _written;

    internal ReadOnlySpan<byte> WrittenSpan => _buffer.AsSpan(0, _written);

    internal static ZLinkMessagePackBufferWriter Take()
    {
        var writer = _scratch ?? new ZLinkMessagePackBufferWriter();
        _scratch = null;
        return writer;
    }

    public void Advance(int count)
    {
        if ((uint)count > (uint)(_buffer.Length - _written))
            throw new ArgumentOutOfRangeException(nameof(count));
        _written += count;
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        EnsureCapacity(sizeHint);
        return _buffer.AsMemory(_written);
    }

    public Span<byte> GetSpan(int sizeHint = 0)
    {
        EnsureCapacity(sizeHint);
        return _buffer.AsSpan(_written);
    }

    /// <summary>Gives the writer back to the thread. The caller must not use it again.</summary>
    public void Dispose()
    {
        if (_buffer.Length > RetainedCapacity || _scratch is not null)
            ReplaceBuffer([]);
        _written = 0;
        _scratch ??= this;
    }

    private void EnsureCapacity(int sizeHint)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(sizeHint);
        var required = checked(_written + Math.Max(sizeHint, 1));
        if (required <= _buffer.Length)
            return;

        var expanded = ArrayPool<byte>.Shared.Rent(Math.Max(required, RetainedCapacity));
        WrittenSpan.CopyTo(expanded);
        ReplaceBuffer(expanded);
    }

    // The shared pool hands the array to other code, so the payload bytes are cleared first.
    private void ReplaceBuffer(byte[] buffer)
    {
        _buffer.AsSpan(0, _written).Clear();
        if (_buffer.Length > 0)
            ArrayPool<byte>.Shared.Return(_buffer);
        _buffer = buffer;
    }
}
