using Systems.Zlink;

namespace Zlink.Framework.UnitTests;

internal static class MessageTestAssertions
{
    internal static bool IsDisposed(Message message)
    {
        if (message.Size != 0 || !message.AsReadOnlySpan().IsEmpty)
            return false;

        try
        {
            return message.RefCount == 0;
        }
        catch (ZlinkConfigException error)
            when (error.Result == ZlinkConfigException.ErrorCode.InvalidHandle)
        {
            return false;
        }
    }
}
