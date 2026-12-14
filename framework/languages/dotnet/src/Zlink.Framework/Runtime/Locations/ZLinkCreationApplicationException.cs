namespace Zlink.Framework.Runtime.Locations;

internal sealed class ZLinkCreationApplicationException(Exception cause)
    : Exception(cause.Message, cause)
{
    internal static Exception UnwrapPrimary(Exception exception) =>
        exception switch
        {
            ZLinkCreationApplicationException application => application.InnerException!,
            AggregateException aggregate => new AggregateException(
                aggregate.InnerExceptions.Select(
                    (inner, index) => index == 0 ? UnwrapPrimary(inner) : inner
                )
            ),
            _ => exception,
        };

    internal static bool IsPrimary(Exception exception)
    {
        while (exception is AggregateException { InnerException: { } primary })
            exception = primary;
        return exception is ZLinkCreationApplicationException;
    }
}
