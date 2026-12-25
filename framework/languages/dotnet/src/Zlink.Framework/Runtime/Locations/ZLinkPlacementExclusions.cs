namespace Zlink.Framework.Runtime.Locations;

/// <summary>The targets that one create operation no longer selects.</summary>
internal sealed class ZLinkPlacementExclusions
{
    private readonly HashSet<(RoutingId Rid, ulong Generation)> _nodes = [];
    private readonly HashSet<(
        RoutingId Rid,
        ulong Generation,
        ulong Revision,
        ZLinkLocationOwnerToken Owner
    )> _records = [];

    /// <summary>Excludes every record of the target's node lifecycle.</summary>
    internal void ExcludeNode(ZLinkMeshNodeDescriptor target) =>
        _nodes.Add((target.Rid, target.LifecycleGeneration));

    /// <summary>
    /// Excludes only the record that the Store found ineligible. An owner lease can change
    /// without a new descriptor revision, so both identify the record.
    /// </summary>
    internal void ExcludeRecord(ZLinkMeshNodeDescriptor target) => _records.Add(RecordOf(target));

    internal bool Contains(ZLinkMeshNodeDescriptor candidate) =>
        _nodes.Contains((candidate.Rid, candidate.LifecycleGeneration))
        || _records.Contains(RecordOf(candidate));

    private static (RoutingId, ulong, ulong, ZLinkLocationOwnerToken) RecordOf(
        ZLinkMeshNodeDescriptor descriptor
    ) =>
        (
            descriptor.Rid,
            descriptor.LifecycleGeneration,
            descriptor.DescriptorRevision,
            new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration)
        );
}
