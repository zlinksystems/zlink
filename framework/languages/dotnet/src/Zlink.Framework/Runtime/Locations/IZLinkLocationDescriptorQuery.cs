namespace Zlink.Framework.Runtime.Locations;

internal interface IZLinkLocationDescriptorQuery
{
    // A null signal means the caller owns the periodic Store read.
    ValueTask<Task?> ObservationChangedAsync(
        string meshName,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult<Task?>(null);

    ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodeDescriptorsAsync(
        string meshName,
        ZLinkPageRequest page = default,
        CancellationToken cancellationToken = default
    );
}
