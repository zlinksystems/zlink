namespace Zlink.Framework.Runtime.Streams;

internal static class ZLinkReservedMetadataKey
{
    internal static bool IsReserved(string key) =>
        key.StartsWith("__zlink.", StringComparison.Ordinal)
        || key.StartsWith("$zlink.", StringComparison.Ordinal);
}
