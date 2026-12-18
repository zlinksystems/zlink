// SPDX-License-Identifier: MPL-2.0

using System.Text;

namespace Systems.Zlink;

internal static class PublishTopicEncoding
{
    internal const int StackBufferSize = 256;

    internal static ReadOnlySpan<byte> EncodeNullTerminatedUtf8(string topic,
        Span<byte> scratch)
    {
        var text = topic.AsSpan();
        if (text.Length < scratch.Length
            && Encoding.UTF8.TryGetBytes(text, scratch[..^1], out int written))
        {
            scratch[written] = 0;
            return scratch[..(written + 1)];
        }

        var encoded = new byte[checked(Encoding.UTF8.GetByteCount(text) + 1)];
        Encoding.UTF8.GetBytes(text, encoded);
        return encoded;
    }
}
