using System.Buffers.Binary;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Systems.Zlink;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

// Location runtime canonical Store records and service-wire-v1 authority payload.
// Read only fields asserted by the outage scenario; use runtime codecs for canonical keys.
internal static class OutageCanonicalStoreReader
{
    internal sealed record Authority(
        ulong ObjectGeneration,
        ulong AuthorityOwnerGeneration,
        string OwnerId,
        long OwnerLeaseGeneration,
        byte[] Payload
    );

    internal sealed record Relocation(
        string SourceOwnerId,
        ulong SourceOwnerLeaseGeneration,
        string CoordinatorOwnerId,
        ulong CoordinatorLeaseGeneration
    );

    internal static ZLinkStoreKey ActorKey(string actorId) =>
        ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
        );

    internal static ZLinkStoreKey OwnerKey(string ownerId) =>
        ZLinkProviderLocationRepository.OwnerKey(ownerId);

    internal static ZLinkStoreKey MeshKey(string meshName, RoutingId rid) =>
        ZLinkProviderLocationRepository.MeshKey(meshName, rid);

    private static readonly Lazy<MethodInfo> AuthorityIsolationKey = new(() =>
        typeof(ZLinkProviderLocationRepository).GetMethod(
            "IsolationKey",
            BindingFlags.Static | BindingFlags.NonPublic
        )!
    );

    internal static ZLinkStoreKey IsolationKey(ZLinkStoreKey authority) =>
        (ZLinkStoreKey)AuthorityIsolationKey.Value.Invoke(null, [authority])!;

    internal static string MeshPrefix(string meshName) =>
        ZLinkProviderLocationRepository.MeshPrefix(meshName);

    private static JsonDocument Record(ReadOnlyMemory<byte> bytes)
    {
        var document = JsonDocument.Parse(bytes);
        if (document.RootElement.GetProperty("recordVersion").GetInt32() != 1)
        {
            document.Dispose();
            throw new InvalidDataException("Unknown canonical Store record version.");
        }
        return document;
    }

    private static ulong Unsigned(JsonElement record, string field) =>
        ulong.Parse(record.GetProperty(field).GetString()!, CultureInfo.InvariantCulture);

    internal static Authority ReadAuthority(ReadOnlyMemory<byte> bytes)
    {
        using var document = Record(bytes);
        var record = document.RootElement;
        return new(
            Unsigned(record, "objectGeneration"),
            Unsigned(record, "authorityOwnerGeneration"),
            record.GetProperty("ownerId").GetString()!,
            checked((long)Unsigned(record, "ownerLeaseGeneration")),
            record.GetProperty("payload").GetBytesFromBase64()
        );
    }

    internal static long ReadOwnerLease(ReadOnlyMemory<byte> bytes)
    {
        using var document = Record(bytes);
        return checked((long)Unsigned(document.RootElement, "leaseGeneration"));
    }

    internal static (string OwnerId, long LeaseGeneration) ReadDescriptorOwner(
        ReadOnlyMemory<byte> bytes
    )
    {
        using var document = Record(bytes);
        var descriptor = document.RootElement.GetProperty("descriptor");
        var owner = descriptor.GetProperty("ownerId").GetString()!;
        var lease = Unsigned(descriptor, "leaseGeneration");
        if (
            owner != document.RootElement.GetProperty("ownerId").GetString()
            || lease != Unsigned(document.RootElement, "leaseGeneration")
        )
            throw new InvalidDataException("Canonical descriptor owner fields disagree.");
        return (owner, checked((long)lease));
    }

    internal sealed record ActorPayload(
        byte State,
        byte OperationKind,
        string ActorId,
        string ActorType,
        string Spot,
        byte SpotKind,
        RoutingId OwnerRid,
        ulong NodeGeneration,
        bool SteadyReady
    );

    internal static ActorPayload ReadActorPayload(byte[] payload)
    {
        var body = AuthorityBody(payload);
        var operation = body.U8();
        if (body.U8() != 1)
            throw new InvalidDataException("Expected an Actor authority payload.");
        var actor = new Reader(body.Take(body.U16()));
        var actorType = actor.Text8();
        var actorId = actor.Text8();
        var state = actor.U8();
        var spot = actor.Text8();
        actor.Skip(8); // currentSpotGeneration
        var spotKind = actor.U8();
        _ = body.Text8(); // ownerId
        body.Skip(8); // ownerLeaseGeneration
        _ = body.Text8(); // ownerMeshName
        var ownerRid = RoutingId.From(body.Take(body.U8()));
        var nodeGeneration = body.U64();
        var steadyReady =
            operation == 0
            && state == 1
            && actor.End
            && spotKind is 1 or 2
            && body.U8() == 0
            && body.U32() == 0 // no relocation state
            && body.U8() == 0
            && body.U32() == 0 // no activation recovery state
            && body.End;
        return new(
            state,
            operation,
            actorId,
            actorType,
            spot,
            spotKind,
            ownerRid,
            nodeGeneration,
            steadyReady
        );
    }

    internal static bool IsSteadyReady(byte[] payload) => ReadActorPayload(payload).SteadyReady;

    internal static int ReadPlacementWeight(ReadOnlyMemory<byte> bytes)
    {
        using var document = Record(bytes);
        return document
            .RootElement.GetProperty("descriptor")
            .GetProperty("placementWeight")
            .GetInt32();
    }

    private static readonly Lazy<MethodInfo> ReadAuthorityAggregate = new(() =>
        typeof(Zlink.Framework.Contracts.Locations.ZLinkLocationOptions)
            .Assembly.GetType(
                "Zlink.Framework.Runtime.Locations.ZLinkAuthorityAggregateCodec",
                throwOnError: true
            )!
            .GetMethod("Read", BindingFlags.Static | BindingFlags.NonPublic)!
    );

    internal static Relocation? ReadRelocation(ReadOnlyMemory<byte> bytes)
    {
        using var document = Record(bytes);
        if (
            !document.RootElement.TryGetProperty("aggregate", out var aggregate)
            || aggregate.ValueKind == JsonValueKind.Null
        )
            return null;

        var relocation = ReadAuthorityAggregate.Value.Invoke(null, [aggregate]);
        if (relocation is null)
            return null;

        var relocationType = relocation.GetType();
        var source = relocationType.GetProperty("Source")!.GetValue(relocation)!;
        var coordinator = relocationType.GetProperty("Coordinator")!.GetValue(relocation)!;
        return new(
            (string)source.GetType().GetProperty("OwnerId")!.GetValue(source)!,
            (ulong)source.GetType().GetProperty("OwnerLeaseGeneration")!.GetValue(source)!,
            (string)coordinator.GetType().GetProperty("OwnerId")!.GetValue(coordinator)!,
            (ulong)coordinator.GetType().GetProperty("OwnerLeaseGeneration")!.GetValue(coordinator)!
        );
    }

    private static Reader AuthorityBody(byte[] payload)
    {
        var envelope = new Reader(payload);
        if (
            !envelope.Take(4).AsSpan().SequenceEqual("ZLAU"u8)
            || envelope.U8() != 1
            || envelope.U16() != 0
        )
            throw new InvalidDataException("Unknown canonical authority envelope.");
        var body = envelope.Take(checked((int)envelope.U32()));
        var checksum = envelope.U32();
        if (!envelope.End || checksum != Crc32C(payload.AsSpan(0, payload.Length - 4)))
            throw new InvalidDataException("Invalid canonical authority checksum or length.");
        return new Reader(body);
    }

    private static uint Crc32C(ReadOnlySpan<byte> bytes)
    {
        var crc = uint.MaxValue;
        foreach (var value in bytes)
        {
            crc ^= value;
            for (var bit = 0; bit < 8; bit++)
                crc = (crc >> 1) ^ ((crc & 1) == 0 ? 0 : 0x82f63b78u);
        }
        return ~crc;
    }

    private sealed class Reader(byte[] bytes)
    {
        private int _offset;
        internal bool End => _offset == bytes.Length;

        internal byte[] Take(int count)
        {
            if (count < 0 || count > bytes.Length - _offset)
                throw new InvalidDataException("Truncated canonical authority payload.");
            var result = bytes.AsSpan(_offset, count).ToArray();
            _offset += count;
            return result;
        }

        internal void Skip(int count) => _ = Take(count);

        internal byte U8() => Take(1)[0];

        internal ushort U16() => BinaryPrimitives.ReadUInt16BigEndian(Take(2));

        internal uint U32() => BinaryPrimitives.ReadUInt32BigEndian(Take(4));

        internal ulong U64() => BinaryPrimitives.ReadUInt64BigEndian(Take(8));

        internal string Text8() => new UTF8Encoding(false, true).GetString(Take(U8()));
    }
}
