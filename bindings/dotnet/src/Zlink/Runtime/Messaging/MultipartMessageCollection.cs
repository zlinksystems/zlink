// SPDX-License-Identifier: MPL-2.0

using System.Collections;
using System.Buffers;

namespace Systems.Zlink;

/// <summary>
///     Read-only part list of one received record. It owns its parts until
///     Dispose or TakeMessages. Records of one or two parts keep them in
///     fields; longer records use a (possibly pooled) array.
/// </summary>
internal sealed class MultipartMessageCollection : IReadOnlyList<Message>, IDisposable
{
    private readonly int _count;
    private readonly bool _rented;
    private Message? _first;
    private Message? _second;
    private Message[]? _overflow;
    private bool _live = true;

    private MultipartMessageCollection(Message[] messages, int count, bool rented)
    {
        _count = count < 0 ? messages.Length : count;
        _rented = rented;
        _overflow = messages;
    }

    private MultipartMessageCollection(Message first, Message? second)
    {
        _count = second == null ? 1 : 2;
        _first = first;
        _second = second;
    }

    internal bool IsSinglePart => Count == 1;

    public void Dispose()
    {
        if (!_live)
            return;
        _live = false;

        for (var i = 0; i < _count; i++)
            Part(i).DisposeNativeOwned();
        ReleaseStorage();
    }

    public int Count => _count;

    public Message this[int index]
    {
        get
        {
            if (!_live)
                throw new ObjectDisposedException(nameof(MultipartMessageCollection));
            if ((uint)index >= (uint)_count)
                throw new ArgumentOutOfRangeException(nameof(index));
            return Part(index);
        }
    }

    public IEnumerator<Message> GetEnumerator()
    {
        if (!_live)
            throw new ObjectDisposedException(nameof(MultipartMessageCollection));
        for (var i = 0; i < _count; i++)
            yield return this[i];
    }

    IEnumerator IEnumerable.GetEnumerator()
    {
        return GetEnumerator();
    }

    internal static MultipartMessageCollection FromMessages(Message[] messages,
        int count = -1, bool rented = false)
    {
        return new MultipartMessageCollection(messages ?? Array.Empty<Message>(),
            count, rented);
    }

    internal static MultipartMessageCollection FromSingle(Message message)
    {
        if (message == null)
            throw new ArgumentNullException(nameof(message));
        return new MultipartMessageCollection(message, null);
    }

    internal static MultipartMessageCollection FromPair(Message first, Message second)
    {
        return new MultipartMessageCollection(first, second);
    }

    internal Message[] TakeMessages()
    {
        if (!_live)
            return Array.Empty<Message>();
        _live = false;
        // Public ownership transfer needs independent, exact-length storage.
        // The collection's private pooled buffer cannot escape its lifetime.
        Message[] result = _overflow switch
        {
            null when _second != null => new[] { _first!, _second },
            null => new[] { _first! },
            _ when _rented => _overflow.AsSpan(0, _count).ToArray(),
            _ => _overflow,
        };
        ReleaseStorage();
        return result;
    }

    private Message Part(int index)
    {
        return _overflow != null ? _overflow[index]
            : index == 0 ? _first! : _second!;
    }

    private void ReleaseStorage()
    {
        if (_overflow != null && _rented)
            ArrayPool<Message>.Shared.Return(_overflow, clearArray: true);
        _overflow = null;
        _first = null;
        _second = null;
    }
}
