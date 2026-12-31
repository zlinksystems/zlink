using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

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

internal enum PlacementRefusal
{
    Terminal,
    ExcludeRun,
    RefreshAuthority,
}

internal static class ZLinkPlacementFailure
{
    internal static bool BeforeSubmission(Exception error) =>
        error
            is ZlinkSubmitException
            {
                Result: ZlinkSubmitException.ErrorCode.NotConnected
                    or ZlinkSubmitException.ErrorCode.NotFound
                    or ZlinkSubmitException.ErrorCode.NotAdmitted,
            };

    internal static PlacementRefusal Classify(Exception error) =>
        error is ZLinkFrameworkException failure
            ? failure.FrameworkFailureCode switch
            {
                (int)Pb.FrameworkErrorCode.RouteNotConnected => PlacementRefusal.ExcludeRun,
                (int)Pb.FrameworkErrorCode.ActorLocationStale
                or (int)Pb.FrameworkErrorCode.SpotMoving
                or (int)Pb.FrameworkErrorCode.SpotGenerationStale =>
                    PlacementRefusal.RefreshAuthority,
                _ => PlacementRefusal.Terminal,
            }
            : PlacementRefusal.Terminal;
}

/// <summary>The placement state belongs to the existing call. Only a refusal allocates exclusions.</summary>
internal abstract class ZLinkInstancePlacement
{
    private ZLinkPlacementExclusions? _excluded;

    internal MeshOperationId? OperationId { get; set; }
    internal ulong? DeadlineUnixMs { get; set; }
    internal ZLinkFrameworkException? LastRefusal { get; private set; }

    internal bool Excludes(ZLinkMeshNodeDescriptor target) => _excluded?.Contains(target) == true;

    internal void Refuse(ZLinkMeshNodeDescriptor target, ZLinkFrameworkException failure)
    {
        (_excluded ??= new ZLinkPlacementExclusions()).ExcludeNode(target);
        LastRefusal = failure;
    }
}
