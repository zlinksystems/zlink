namespace Zlink.Framework.Runtime.Locations;

internal static class ZLinkDirectRelocationInventory
{
    internal static string Digest(
        ZLinkAuthorityKey key,
        string originalStoreVersion,
        ReadOnlyMemory<byte> sourcePayload
    ) =>
        ZLinkAggregateInventory.Plan([
            new(
                key,
                originalStoreVersion,
                ZLinkAuthorityGenerationTransition.NewOwner,
                sourcePayload,
                ZLinkAggregateInventory.NoMembershipMutation
            ),
        ]);
}
