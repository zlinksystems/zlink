using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Runtime.Streams;

internal sealed record ZLinkStreamWireError(string? Code, string? Message)
{
    public static ZLinkStreamWireError FromException(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return new ZLinkStreamWireError(
            ZLinkErrorWireNames.NameOf(exception),
            ZLinkErrorWireNames.MessageOf(exception)
        );
    }
}
