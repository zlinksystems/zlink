// SPDX-License-Identifier: MPL-2.0

using System.Collections;

namespace Systems.Zlink;

internal sealed class MultipartMessageCollection : IReadOnlyList<Message>, IDisposable
{
    private readonly int _count;
    private Message[]? _messages;

    private MultipartMessageCollection(Message[] messages)
    {
        _messages = messages;
        _count = messages.Length;
    }

    internal bool IsSinglePart => Count == 1;

    public void Dispose()
    {
        var messages = _messages;
        if (messages == null)
            return;
        _messages = null;

        for (var i = 0; i < _count; i++)
            messages[i].DisposeNativeOwned();
    }

    public int Count => _count;

    public Message this[int index]
    {
        get
        {
            var messages = GetMessages();
            if ((uint)index >= (uint)_count)
                throw new ArgumentOutOfRangeException(nameof(index));
            return messages[index];
        }
    }

    public IEnumerator<Message> GetEnumerator()
    {
        _ = GetMessages();
        for (var i = 0; i < _count; i++)
            yield return this[i];
    }

    IEnumerator IEnumerable.GetEnumerator()
    {
        return GetEnumerator();
    }

    internal static MultipartMessageCollection FromMessages(Message[] messages)
    {
        return new MultipartMessageCollection(messages ?? Array.Empty<Message>());
    }

    internal static MultipartMessageCollection FromSingle(Message message)
    {
        if (message == null)
            throw new ArgumentNullException(nameof(message));
        return new MultipartMessageCollection(new[] { message });
    }

    internal Message[] TakeMessages()
    {
        var messages = _messages;
        if (messages == null)
            return Array.Empty<Message>();
        _messages = null;
        return messages;
    }

    private Message[] GetMessages()
    {
        return _messages
               ?? throw new ObjectDisposedException(nameof(MultipartMessageCollection));
    }
}
