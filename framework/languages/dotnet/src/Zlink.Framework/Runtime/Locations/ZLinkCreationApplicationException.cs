namespace Zlink.Framework.Runtime.Locations;

internal sealed class ZLinkCreationApplicationException(Exception cause)
    : Exception(cause.Message, cause)
{
    internal static bool IsPrimary(Exception exception)
    {
        while (exception is AggregateException { InnerException: { } primary })
            exception = primary;
        return exception is ZLinkCreationApplicationException;
    }
}
