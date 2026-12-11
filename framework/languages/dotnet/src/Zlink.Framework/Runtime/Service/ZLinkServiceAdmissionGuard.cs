using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;
using Systems.Zlink.Framework.Runtime.Protocol;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal enum ZLinkServiceAdmissionDecision
{
    Accept = 1,
    Idempotent,
    Reject,
}

internal enum ZLinkServiceConnectionDirection
{
    Inbound = 1,
    Outbound,
}

internal static class ZLinkServiceAdmissionGuard
{
    internal static ZLinkServiceAdmissionDecision Evaluate(
        ZLinkServiceWireCodec.AdmissionRecord? current,
        WireCommand command,
        ZLinkServiceWireCodec.AdmissionRecord incoming
    )
    {
        if (current is null)
            return command == WireCommand.Update
                ? ZLinkServiceAdmissionDecision.Reject
                : ZLinkServiceAdmissionDecision.Accept;

        var existing = current.Value;
        if (incoming.LifecycleGeneration != existing.LifecycleGeneration)
            return command == WireCommand.Update
                ? ZLinkServiceAdmissionDecision.Reject
                : ZLinkServiceAdmissionDecision.Accept;

        if (incoming.DescriptorRevision < existing.DescriptorRevision)
            return ZLinkServiceAdmissionDecision.Reject;
        if (incoming.DescriptorRevision == existing.DescriptorRevision)
            return Equals(incoming.Descriptor, existing.Descriptor)
                ? ZLinkServiceAdmissionDecision.Idempotent
                : ZLinkServiceAdmissionDecision.Reject;
        if (command != WireCommand.Update)
            return ZLinkServiceAdmissionDecision.Reject;

        return ImmutableFieldsMatch(existing, incoming)
            ? ZLinkServiceAdmissionDecision.Accept
            : ZLinkServiceAdmissionDecision.Reject;
    }

    internal static bool MatchesExpectedRoute(
        string expectedEndpoint,
        string expectedSecurityIdentity,
        ulong expectedLifecycleGeneration,
        ZLinkServiceWireCodec.AdmissionRecord incoming
    ) =>
        string.Equals(expectedEndpoint, incoming.AdvertisedEndpoint, StringComparison.Ordinal)
        && string.Equals(
            expectedSecurityIdentity,
            incoming.SecurityIdentity,
            StringComparison.Ordinal
        )
        && (
            expectedLifecycleGeneration == 0
            || expectedLifecycleGeneration == incoming.LifecycleGeneration
        );

    internal static bool MatchesExpectedTransportRoute(
        string expectedEndpoint,
        string expectedSecurityIdentity,
        string authenticatedSecurityIdentity,
        ulong expectedLifecycleGeneration,
        ZLinkServiceWireCodec.AdmissionRecord incoming
    ) =>
        MatchesExpectedRoute(
            expectedEndpoint,
            expectedSecurityIdentity,
            expectedLifecycleGeneration,
            incoming
        )
        && string.Equals(
            expectedSecurityIdentity,
            authenticatedSecurityIdentity,
            StringComparison.Ordinal
        );

    private static bool ImmutableFieldsMatch(
        ZLinkServiceWireCodec.AdmissionRecord existing,
        ZLinkServiceWireCodec.AdmissionRecord incoming
    )
    {
        if (
            !string.Equals(existing.MeshName, incoming.MeshName, StringComparison.Ordinal)
            || !string.Equals(
                existing.SecurityIdentity,
                incoming.SecurityIdentity,
                StringComparison.Ordinal
            )
            || !string.Equals(
                existing.AdvertisedEndpoint,
                incoming.AdvertisedEndpoint,
                StringComparison.Ordinal
            )
            || existing.ObjectRole != incoming.ObjectRole
            || existing.ApplicationVersion != incoming.ApplicationVersion
            || existing.Channels.Count != incoming.Channels.Count
        )
            return false;

        foreach (var channel in existing.Channels.Keys)
            if (!incoming.Channels.ContainsKey(channel))
                return false;

        return Equals(
            ImmutableExtension(existing.Descriptor?.Extension),
            ImmutableExtension(incoming.Descriptor?.Extension)
        );
    }

    private static Pb.DescriptorExtension? ImmutableExtension(Pb.DescriptorExtension? source)
    {
        if (source is null)
            return null;

        var result = source.Clone();
        result.RuntimeState = Pb.RuntimeState.Unspecified;
        result.ClearMaintenanceWave();
        result.ClearPlacementWeight();
        result.ActiveCapacityLimit = 0;
        result.ClearPendingCapacityLimit();
        result.ClearActiveCapacityUsed();
        result.ClearPendingCapacityUsed();
        return result;
    }
}
