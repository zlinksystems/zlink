using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

// The durable JSON stores phase names. The ZLAU projection stores the original byte values.
internal sealed record ZLinkAuthorityRelocation(
    Guid RelocationId,
    [property: JsonConverter(typeof(ZLinkCamelCaseEnumJsonConverter<Pb.RelocationPhase>))]
        Pb.RelocationPhase Phase,
    ZLinkAuthorityRelocation.Fence Source,
    ZLinkAuthorityRelocation.TargetFence? Target,
    ZLinkAuthorityRelocation.CoordinatorFence Coordinator,
    string SourceInventorySha256,
    [property: JsonConverter(typeof(ZLinkJsonSerializerOptions.FrameworkUnsigned64JsonConverter))]
        ulong ApplicationVersion
)
{
    internal record Fence(
        string NodeRid,
        [property: JsonConverter(
            typeof(ZLinkJsonSerializerOptions.FrameworkUnsigned64JsonConverter)
        )]
            ulong NodeGeneration,
        string OwnerId,
        [property: JsonConverter(
            typeof(ZLinkJsonSerializerOptions.FrameworkUnsigned64JsonConverter)
        )]
            ulong OwnerLeaseGeneration
    )
    {
        internal Fence Identity => new(NodeRid, NodeGeneration, OwnerId, OwnerLeaseGeneration);
    }

    internal sealed record TargetFence(
        string NodeRid,
        ulong NodeGeneration,
        string OwnerId,
        ulong OwnerLeaseGeneration,
        [property: JsonPropertyOrder(4)]
        [property: JsonConverter(
            typeof(ZLinkJsonSerializerOptions.FrameworkUnsigned64JsonConverter)
        )]
            ulong AttemptGeneration
    ) : Fence(NodeRid, NodeGeneration, OwnerId, OwnerLeaseGeneration);

    internal sealed record CoordinatorFence(
        string NodeRid,
        ulong NodeGeneration,
        string OwnerId,
        ulong OwnerLeaseGeneration,
        [property: JsonPropertyOrder(4)] string ExpectedStoreVersion
    ) : Fence(NodeRid, NodeGeneration, OwnerId, OwnerLeaseGeneration);

    internal ZLinkAuthorityRelocation ProjectCommitted() =>
        Phase == Pb.RelocationPhase.Prepared
            ? this with
            {
                Phase = Pb.RelocationPhase.Committed,
            }
            : this;

    internal static ZLinkCanonicalRelocationAuthorityState? FinishingTarget(
        ZLinkAuthoritySnapshot snapshot
    ) =>
        ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(snapshot, out var state)
        && IsCommittedTargetAuthority(
            snapshot,
            ZLinkServiceWireCodec.FromPersistedRelocationPhase(state.Phase),
            state.State.TargetNodeRid,
            state.State.TargetNodeGeneration,
            state.TargetOwnerId,
            state.TargetOwnerLeaseGeneration
        )
            ? state.State
            : null;

    internal static bool MatchesCommittedTarget(
        ZLinkAuthoritySnapshot authority,
        Guid relocationId,
        ulong? attemptGeneration
    ) =>
        authority.Relocation is { Target: { } target } relocation
        && relocation.RelocationId == relocationId
        && (!attemptGeneration.HasValue || target.AttemptGeneration == attemptGeneration)
        && IsCommittedTargetAuthority(
            authority,
            relocation.Phase,
            target.NodeRid,
            target.NodeGeneration,
            target.OwnerId,
            target.OwnerLeaseGeneration
        );

    internal static bool IsCommittedTargetAuthority(
        ZLinkAuthoritySnapshot authority,
        Pb.RelocationPhase phase,
        string targetNodeRid,
        ulong targetNodeGeneration,
        string targetOwnerId,
        ulong targetOwnerLeaseGeneration
    ) =>
        phase is >= Pb.RelocationPhase.Committed and <= Pb.RelocationPhase.Completed
        && targetNodeRid == authority.Allocation.Descriptor.Rid.ToHex()
        && targetNodeGeneration == authority.Allocation.DescriptorLifecycleGeneration
        && targetOwnerId == authority.OwnerId
        && authority.OwnerLeaseGeneration > 0
        && targetOwnerLeaseGeneration == (ulong)authority.OwnerLeaseGeneration;

    internal bool HoldsRestoreSource(
        Guid relocationId,
        ZLinkAuthoritySnapshot authority,
        Fence coordinator,
        string originalStoreVersion
    ) =>
        Phase is Pb.RelocationPhase.Captured or Pb.RelocationPhase.Prepared
        && HoldsSourceFence(relocationId, authority, coordinator, originalStoreVersion);

    private bool HoldsSourceFence(
        Guid relocationId,
        ZLinkAuthoritySnapshot authority,
        Fence coordinator,
        string originalStoreVersion
    ) =>
        RelocationId == relocationId
        && Source.NodeRid == authority.Allocation.Descriptor.Rid.ToHex()
        && Source.NodeGeneration == authority.Allocation.DescriptorLifecycleGeneration
        && Source.OwnerId == authority.OwnerId
        && authority.OwnerLeaseGeneration > 0
        && Source.OwnerLeaseGeneration == (ulong)authority.OwnerLeaseGeneration
        && Coordinator.NodeRid == coordinator.NodeRid
        && Coordinator.NodeGeneration == coordinator.NodeGeneration
        && Coordinator.OwnerId == coordinator.OwnerId
        && Coordinator.OwnerLeaseGeneration == coordinator.OwnerLeaseGeneration
        && Coordinator.ExpectedStoreVersion == originalStoreVersion;

    internal bool AcceptsAttempt(TargetFence target) =>
        (
            Phase == Pb.RelocationPhase.Captured
            || Phase == Pb.RelocationPhase.Prepared && Target?.Identity == target.Identity
        )
        && (
            Target?.AttemptGeneration is { } current
                ? target.AttemptGeneration == current
                    || current < long.MaxValue && target.AttemptGeneration == current + 1
                : target.AttemptGeneration == FirstAttempt
        );

    internal const ulong FirstAttempt = 1;

    internal static bool IsInitialAggregateAttempt(ZLinkAuthorityRelocation? relocation) =>
        relocation is null
        || relocation
            is { Phase: Pb.RelocationPhase.Prepared, Target.AttemptGeneration: FirstAttempt };

    internal static bool TryReconcilePreparedAttempt(
        ZLinkAuthorityRelocation? current,
        ZLinkAuthorityRelocation? requested,
        out ZLinkAuthorityRelocation? replacement
    )
    {
        replacement = null;
        if (current is null || requested is null)
            return current == requested;
        if (current with { Phase = requested.Phase } == requested)
            return true;
        if (
            current.Phase != Pb.RelocationPhase.Prepared
            || requested.Phase != Pb.RelocationPhase.Prepared
            || requested.Target is not { } target
            || !current.AcceptsAttempt(target)
            || current with { Target = target } != requested
        )
            return false;
        replacement = requested;
        return true;
    }

    internal static bool MatchesAggregateCommitAttempt(
        ZLinkAuthorityRelocation? relocation,
        Guid aggregateId,
        ulong? attempt,
        bool committed
    ) =>
        relocation?.RelocationId == aggregateId
            ? attempt.HasValue && relocation.Target?.AttemptGeneration == attempt
            : committed || !attempt.HasValue;

    internal static ZLinkAuthorityRelocation FromState(
        Guid id,
        ZLinkCanonicalRelocationAuthorityState state,
        string inventorySha256
    ) =>
        new(
            id,
            ZLinkServiceWireCodec.FromPersistedRelocationPhase(state.Phase),
            new(
                state.SourceNodeRid,
                state.SourceNodeGeneration,
                state.SourceOwnerId,
                state.SourceOwnerLeaseGeneration
            ),
            state.TargetAttemptGeneration == 0
                ? null
                : new(
                    state.TargetNodeRid,
                    state.TargetNodeGeneration,
                    state.TargetOwnerId,
                    state.TargetOwnerLeaseGeneration,
                    state.TargetAttemptGeneration
                ),
            new(
                state.CoordinatorNodeRid,
                state.CoordinatorNodeGeneration,
                state.CoordinatorOwnerId,
                state.CoordinatorLeaseGeneration,
                state.CoordinatorExpectedAuthorityStoreVersion
            ),
            inventorySha256,
            checked((ulong)state.ApplicationVersion)
        );

    internal ZLinkCanonicalRelocationAuthorityProjection Project(
        ReadOnlyMemory<byte> payload,
        ulong aggregateGeneration
    )
    {
        var (high, low) = ZLinkStandaloneActorRelocationPrecommitCoordinator.RelocationParts(
            RelocationId
        );
        var state = new ZLinkCanonicalRelocationAuthorityState(
            high,
            low,
            Target?.AttemptGeneration ?? 0,
            Source.NodeRid,
            Source.NodeGeneration,
            Source.OwnerId,
            Source.OwnerLeaseGeneration,
            Target?.NodeRid ?? "",
            Target?.NodeGeneration ?? 0,
            Target?.OwnerId ?? "",
            Target?.OwnerLeaseGeneration ?? 0,
            Coordinator.OwnerId,
            Coordinator.OwnerLeaseGeneration,
            Coordinator.NodeRid,
            Coordinator.NodeGeneration,
            ZLinkServiceWireCodec.ToPersistedRelocationPhase(Phase),
            unchecked((long)ApplicationVersion)
        )
        {
            AggregateGeneration = aggregateGeneration,
            CoordinatorExpectedAuthorityStoreVersion = Coordinator.ExpectedStoreVersion,
            RelocationReference =
                ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
        };
        return new(
            high,
            low,
            state.TargetAttemptGeneration,
            state.TargetOwnerId,
            state.TargetOwnerLeaseGeneration,
            state.Phase,
            state.ApplicationVersion,
            state.RelocationReference,
            0,
            payload,
            state
        )
        {
            AggregateGeneration = aggregateGeneration,
        };
    }
}

internal static class ZLinkAuthorityAggregateCodec
{
    private static readonly string[] MarkerFields =
    [
        "aggregateId",
        "aggregateGeneration",
        "index",
        "expectedStoreVersion",
        "ownerTransition",
        "targetAuthorityOwnerGeneration",
        "authorityPayloadSha256",
        "membershipMutationSha256",
    ];

    internal sealed record ParticipantMarker(
        ZLinkAggregateFence Fence,
        int Index,
        string ExpectedStoreVersion,
        ZLinkAuthorityGenerationTransition OwnerTransition,
        ulong TargetAuthorityOwnerGeneration,
        string AuthorityPayloadSha256,
        string MembershipMutationSha256
    );

    internal static ParticipantMarker? ReadParticipant(JsonElement aggregate)
    {
        if (!aggregate.TryGetProperty("aggregateId", out _))
            return null;
        var id = Text(aggregate, "aggregateId");
        if (
            !Guid.TryParseExact(id, "D", out var aggregateId)
            || aggregateId == Guid.Empty
            || aggregateId.ToString("D") != id
            || !aggregate.TryGetProperty("index", out var indexValue)
            || indexValue.ValueKind != JsonValueKind.Number
            || !indexValue.TryGetInt32(out var index)
            || index < 0
        )
            throw InvalidRecord();
        return new(
            new(aggregateId, NonZero(aggregate, "aggregateGeneration")),
            index,
            Text(aggregate, "expectedStoreVersion"),
            Text(aggregate, "ownerTransition") switch
            {
                "preserve" => ZLinkAuthorityGenerationTransition.Preserve,
                "newOwner" => ZLinkAuthorityGenerationTransition.NewOwner,
                _ => throw InvalidRecord(),
            },
            NonZero(aggregate, "targetAuthorityOwnerGeneration"),
            Hash(aggregate, "authorityPayloadSha256"),
            Hash(aggregate, "membershipMutationSha256")
        );
    }

    internal static JsonElement? WithParticipant(JsonElement? aggregate, ParticipantMarker? marker)
    {
        var fields = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        if (aggregate is { } current && current.TryGetProperty("relocation", out var relocation))
            fields.Add("relocation", relocation);
        if (marker is not null)
        {
            var properties = JsonSerializer.SerializeToElement(
                new
                {
                    aggregateId = marker.Fence.AggregateId.ToString("D"),
                    aggregateGeneration = marker.Fence.AggregateGeneration.ToString(
                        CultureInfo.InvariantCulture
                    ),
                    index = marker.Index,
                    expectedStoreVersion = marker.ExpectedStoreVersion,
                    ownerTransition = marker.OwnerTransition
                    == ZLinkAuthorityGenerationTransition.NewOwner
                        ? "newOwner"
                        : "preserve",
                    targetAuthorityOwnerGeneration = marker.TargetAuthorityOwnerGeneration.ToString(
                        CultureInfo.InvariantCulture
                    ),
                    authorityPayloadSha256 = marker.AuthorityPayloadSha256,
                    membershipMutationSha256 = marker.MembershipMutationSha256,
                }
            );
            foreach (var property in properties.EnumerateObject())
                fields.Add(property.Name, property.Value);
        }
        return fields.Count == 0 ? null : JsonSerializer.SerializeToElement(fields);
    }

    internal static JsonElement? WithoutAbortedAggregate(JsonElement? aggregate, Guid aggregateId)
    {
        if (aggregate is not { } current)
            return null;
        if (!current.TryGetProperty("relocation", out var relocation))
            return null;
        var parsed = Read(current);
        if (parsed is null || parsed.RelocationId == aggregateId)
            return null;
        var fields = new Dictionary<string, JsonElement>(StringComparer.Ordinal)
        {
            ["relocation"] = relocation,
        };
        return JsonSerializer.SerializeToElement(fields);
    }

    internal static ZLinkAuthorityRelocation? Read(JsonElement aggregate)
    {
        if (aggregate.ValueKind != JsonValueKind.Object)
            throw InvalidRecord();
        var count = MarkerFields.Count(name => aggregate.TryGetProperty(name, out _));
        var hasRelocation = aggregate.TryGetProperty("relocation", out var value);
        if ((count != 0 && count != MarkerFields.Length) || (count == 0 && !hasRelocation))
            throw InvalidRecord();
        if (!hasRelocation)
            return null;
        // Every relocation field is required below, so extra or duplicate
        // fields violate the closed Location Store record shape.
        if (value.ValueKind != JsonValueKind.Object || value.EnumerateObject().Count() != 7)
            throw InvalidRecord();
        var id = Text(value, "relocationId");
        if (!Guid.TryParseExact(id, "D", out var relocationId) || relocationId.ToString("D") != id)
            throw InvalidRecord();
        var phaseText = Text(value, "phase");
        if (
            !Enum.TryParse<Pb.RelocationPhase>(phaseText, true, out var phase)
            || phase is < Pb.RelocationPhase.Preparing or > Pb.RelocationPhase.Aborted
            || JsonNamingPolicy.CamelCase.ConvertName(phase.ToString()) != phaseText
        )
            throw InvalidRecord();
        if (
            !value.TryGetProperty("source", out var sourceValue)
            || !value.TryGetProperty("target", out var targetValue)
            || !value.TryGetProperty("coordinator", out var coordinatorValue)
        )
            throw InvalidRecord();
        var source = ReadFence(sourceValue, fieldCount: 4);
        var coordinator = ReadFence(coordinatorValue, fieldCount: 5);
        var target =
            targetValue.ValueKind == JsonValueKind.Null
                ? null
                : ReadFence(targetValue, fieldCount: 5);
        if (
            (
                phase is Pb.RelocationPhase.Preparing or Pb.RelocationPhase.Captured
                && target is not null
            )
            || (
                phase is >= Pb.RelocationPhase.Prepared and <= Pb.RelocationPhase.Completed
                && target is null
            )
        )
            throw InvalidRecord();
        return new(
            relocationId,
            phase,
            source,
            target is null
                ? null
                : new(
                    target.NodeRid,
                    target.NodeGeneration,
                    target.OwnerId,
                    target.OwnerLeaseGeneration,
                    NonZero(targetValue, "attemptGeneration")
                ),
            new(
                coordinator.NodeRid,
                coordinator.NodeGeneration,
                coordinator.OwnerId,
                coordinator.OwnerLeaseGeneration,
                Text(coordinatorValue, "expectedStoreVersion")
            ),
            Hash(value, "sourceInventorySha256"),
            Number(value, "applicationVersion")
        );
    }

    internal static JsonElement? Replace(
        JsonElement? aggregate,
        ZLinkAuthorityRelocation? relocation
    )
    {
        var fields = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        if (aggregate is { } current)
        {
            foreach (var property in current.EnumerateObject())
            {
                if (property.Name != "relocation")
                    fields.Add(property.Name, property.Value);
            }
        }
        if (relocation is not null)
        {
            fields.Add(
                "relocation",
                JsonSerializer.SerializeToElement(relocation, ZLinkJsonSerializerOptions.Default)
            );
        }
        return fields.Count == 0 ? null : JsonSerializer.SerializeToElement(fields);
    }

    private static ZLinkAuthorityRelocation.Fence ReadFence(JsonElement value, int fieldCount)
    {
        if (
            value.ValueKind != JsonValueKind.Object
            || value.EnumerateObject().Count() != fieldCount
        )
            throw InvalidRecord();
        var rid = Text(value, "nodeRid");
        if (rid.Length % 2 != 0 || rid.Length > 510 || !IsLowerHex(rid))
            throw InvalidRecord();
        var nodeGeneration = Number(value, "nodeGeneration");
        var lease = Number(value, "ownerLeaseGeneration");
        if (nodeGeneration == 0 || lease == 0)
            throw InvalidRecord();
        return new(rid, nodeGeneration, Text(value, "ownerId"), lease);
    }

    private static string Text(JsonElement value, string name) =>
        value.ValueKind == JsonValueKind.Object
        && value.TryGetProperty(name, out var field)
        && field.ValueKind == JsonValueKind.String
        && field.GetString() is { Length: > 0 } text
            ? text
            : throw InvalidRecord();

    private static ulong Number(JsonElement value, string name)
    {
        var text = Text(value, name);
        return
            ulong.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var number)
            && text == number.ToString(CultureInfo.InvariantCulture)
            ? number
            : throw InvalidRecord();
    }

    private static ulong NonZero(JsonElement value, string name) =>
        Number(value, name) is var number && number != 0 ? number : throw InvalidRecord();

    private static string Hash(JsonElement value, string name)
    {
        var text = Text(value, name);
        return text.Length == 64 && IsLowerHex(text) ? text : throw InvalidRecord();
    }

    private static bool IsLowerHex(string text) =>
        text.All(character => character is >= '0' and <= '9' or >= 'a' and <= 'f');

    private static InvalidDataException InvalidRecord() =>
        new("The Location Store authority aggregate relocation record is invalid.");
}
