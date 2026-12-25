namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkLocationRuntime
{
    internal Func<
        object,
        ValueTask<ZLinkAuthoritySnapshot?>
    >? ReadPreservedAuthorityAsync { get; set; }

    internal Func<
        CancellationToken,
        ValueTask<IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>>
    >? SubmitRecoveryDescriptorsAsync { get; set; }
}
