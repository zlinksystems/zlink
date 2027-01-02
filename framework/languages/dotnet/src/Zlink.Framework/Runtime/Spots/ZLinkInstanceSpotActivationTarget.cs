using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using System.Text;
using Systems.Zlink.Framework.Runtime.Protocol;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

internal enum ZLinkInstanceSpotAuthorityState : byte
{
    Creating = 1,
    Ready = 2,
    Closing = 3,
}

internal sealed record ZLinkInstanceSpotAuthorityPayload(
    ZLinkInstanceSpotAuthorityState State,
    string SpotId,
    string StableType,
    string MeshName,
    RoutingId NodeRid,
    ulong NodeGeneration,
    string OwnerId,
    ulong OwnerLeaseGeneration
);

internal static class ZLinkInstanceSpotAuthorityPayloadCodec
{
    internal static byte[] Encode(ZLinkInstanceSpotAuthorityPayload payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        var instance = new Writer();
        instance.Text8(payload.StableType);
        instance.Text8(payload.SpotId);
        var spot = new Writer();
        spot.U8(
            payload.State switch
            {
                ZLinkInstanceSpotAuthorityState.Creating => (byte)
                    ServiceWireCodec.InstanceAuthorityState.ColdActivating,
                ZLinkInstanceSpotAuthorityState.Ready => (byte)
                    ServiceWireCodec.InstanceAuthorityState.Ready,
                ZLinkInstanceSpotAuthorityState.Closing => (byte)
                    ServiceWireCodec.InstanceAuthorityState.Closing,
                _ => throw new ArgumentOutOfRangeException(nameof(payload)),
            }
        );
        spot.U16(checked((ushort)instance.Count));
        spot.Bytes(instance.WrittenSpan);
        var identity = new Writer();
        identity.U8((byte)ServiceWireCodec.SpotKind.Instance);
        identity.U16(checked((ushort)spot.Count));
        identity.Bytes(spot.WrittenSpan);

        var body = new Writer();
        body.U8(
            payload.State == ZLinkInstanceSpotAuthorityState.Creating
                ? (byte)ServiceWireCodec.AuthorityOperationKind.ColdActivation
                : (byte)ServiceWireCodec.AuthorityOperationKind.Steady
        );
        body.U8((byte)ServiceWireCodec.AuthorityObjectKind.Spot);
        body.U16(checked((ushort)identity.Count));
        body.Bytes(identity.WrittenSpan);
        body.Text8(payload.OwnerId);
        body.NonZeroU64(payload.OwnerLeaseGeneration);
        body.Text8(payload.MeshName);
        body.Rid(payload.NodeRid);
        body.NonZeroU64(payload.NodeGeneration);
        body.U8(0);
        body.U32(0);
        // Location runtime §3.4: the activation recovery section is always empty.
        body.U8(0);
        body.U32(0);

        var result = new Writer();
        result.Bytes(ZLinkCanonicalRelocationAuthorityStateCodec.AuthorityMagic);
        result.U8(ZLinkCanonicalRelocationAuthorityStateCodec.AuthorityVersion);
        result.U16(0);
        result.U32(checked((uint)body.Count));
        result.Bytes(body.WrittenSpan);
        result.U32(Zlink.Framework.Runtime.Locations.ZLinkCrc32C.Compute(result.WrittenSpan));
        if (result.Count > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes)
            throw new ArgumentOutOfRangeException(nameof(payload));
        return result.ToArray();
    }

    internal static bool TryDecode(
        ReadOnlySpan<byte> encoded,
        out ZLinkInstanceSpotAuthorityPayload payload
    )
    {
        payload = null!;
        try
        {
            if (
                encoded.Length < ZLinkCanonicalRelocationAuthorityStateCodec.MinimumEnvelopeBytes
                || encoded.Length > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes
                || !encoded[..ZLinkCanonicalRelocationAuthorityStateCodec.MagicBytes]
                    .SequenceEqual(ZLinkCanonicalRelocationAuthorityStateCodec.AuthorityMagic)
            )
                return false;
            var reader = new Reader(encoded);
            reader.Skip(ZLinkCanonicalRelocationAuthorityStateCodec.MagicBytes);
            if (
                reader.U8() != ZLinkCanonicalRelocationAuthorityStateCodec.AuthorityVersion
                || reader.U16() != 0
            )
                return false;
            var body = reader.Slice(checked((int)reader.U32()));
            var checksumOffset = reader.Offset;
            if (
                reader.U32()
                    != Zlink.Framework.Runtime.Locations.ZLinkCrc32C.Compute(
                        encoded[..checksumOffset]
                    )
                || !reader.End
            )
                return false;
            var operation = body.U8();
            if (body.U8() != (byte)ServiceWireCodec.AuthorityObjectKind.Spot)
                return false;
            var identity = body.Slice(body.U16());
            if (identity.U8() != (byte)ServiceWireCodec.SpotKind.Instance)
                return false;
            var spot = identity.Slice(identity.U16());
            var instanceState = spot.U8();
            var instance = spot.Slice(spot.U16());
            var stableType = instance.Text8();
            var spotId = instance.Text8();
            if (!instance.End || !spot.End || !identity.End)
                return false;
            var state = instanceState switch
            {
                (byte)ServiceWireCodec.InstanceAuthorityState.ColdActivating
                    when operation
                        == (byte)ServiceWireCodec.AuthorityOperationKind.ColdActivation =>
                    ZLinkInstanceSpotAuthorityState.Creating,
                (byte)ServiceWireCodec.InstanceAuthorityState.Ready
                    when operation == (byte)ServiceWireCodec.AuthorityOperationKind.Steady =>
                    ZLinkInstanceSpotAuthorityState.Ready,
                (byte)ServiceWireCodec.InstanceAuthorityState.Closing
                    when operation == (byte)ServiceWireCodec.AuthorityOperationKind.Steady =>
                    ZLinkInstanceSpotAuthorityState.Closing,
                _ => (ZLinkInstanceSpotAuthorityState)0,
            };
            if (state == 0)
                return false;
            var ownerId = body.Text8();
            var ownerLeaseGeneration = body.NonZeroU64();
            var meshName = body.Text8();
            var nodeRid = body.Rid();
            var nodeGeneration = body.NonZeroU64();
            // Neither relocation state nor the activation recovery section of §3.4.
            if (body.U8() != 0 || body.U32() != 0 || body.U8() != 0 || body.U32() != 0 || !body.End)
                return false;
            payload = new ZLinkInstanceSpotAuthorityPayload(
                state,
                spotId,
                stableType,
                meshName,
                nodeRid,
                nodeGeneration,
                ownerId,
                ownerLeaseGeneration
            );
            return true;
        }
        catch (Exception error)
            when (error
                    is InvalidDataException
                        or OverflowException
                        or DecoderFallbackException
                        or ArgumentException
            )
        {
            return false;
        }
    }

    private sealed class Writer
    {
        private readonly MemoryStream stream = new();
        internal int Count => checked((int)stream.Length);
        internal ReadOnlySpan<byte> WrittenSpan => stream.GetBuffer().AsSpan(0, Count);

        internal void U8(byte value) => stream.WriteByte(value);

        internal void U16(ushort value)
        {
            Span<byte> bytes = stackalloc byte[2];
            BinaryPrimitives.WriteUInt16BigEndian(bytes, value);
            stream.Write(bytes);
        }

        internal void U32(uint value)
        {
            Span<byte> bytes = stackalloc byte[4];
            BinaryPrimitives.WriteUInt32BigEndian(bytes, value);
            stream.Write(bytes);
        }

        internal void NonZeroU64(ulong value)
        {
            if (value == 0)
                throw new ArgumentOutOfRangeException(nameof(value));
            Span<byte> bytes = stackalloc byte[8];
            BinaryPrimitives.WriteUInt64BigEndian(bytes, value);
            stream.Write(bytes);
        }

        internal void Text8(string value)
        {
            var bytes = TextBytes(value, byte.MaxValue);
            U8(checked((byte)bytes.Length));
            Bytes(bytes);
        }

        internal void Rid(RoutingId value)
        {
            var bytes = value.ToBytes();
            if (bytes.Length is 0 or > byte.MaxValue)
                throw new ArgumentOutOfRangeException(nameof(value));
            U8(checked((byte)bytes.Length));
            Bytes(bytes);
        }

        internal void Bytes(ReadOnlySpan<byte> value) => stream.Write(value);

        internal byte[] ToArray() => stream.ToArray();

        private static byte[] TextBytes(string value, int maximum)
        {
            var bytes = new UTF8Encoding(false, true).GetBytes(value);
            if (bytes.Length is 0 || bytes.Length > maximum || value.Contains('\0'))
                throw new ArgumentOutOfRangeException(nameof(value));
            return bytes;
        }
    }

    private ref struct Reader(ReadOnlySpan<byte> source)
    {
        private readonly ReadOnlySpan<byte> source = source;
        internal int Offset { get; private set; }
        internal bool End => Offset == source.Length;

        internal void Skip(int count)
        {
            Require(count);
            Offset += count;
        }

        internal byte U8()
        {
            Require(1);
            return source[Offset++];
        }

        internal ushort U16()
        {
            Require(2);
            var value = BinaryPrimitives.ReadUInt16BigEndian(source[Offset..]);
            Offset += 2;
            return value;
        }

        internal uint U32()
        {
            Require(4);
            var value = BinaryPrimitives.ReadUInt32BigEndian(source[Offset..]);
            Offset += 4;
            return value;
        }

        internal ulong NonZeroU64()
        {
            Require(8);
            var value = BinaryPrimitives.ReadUInt64BigEndian(source[Offset..]);
            Offset += 8;
            if (value == 0)
                throw new InvalidDataException();
            return value;
        }

        internal Reader Slice(int count)
        {
            Require(count);
            var value = new Reader(source.Slice(Offset, count));
            Offset += count;
            return value;
        }

        internal ReadOnlySpan<byte> Bytes(int count)
        {
            Require(count);
            var value = source.Slice(Offset, count);
            Offset += count;
            return value;
        }

        internal string Text8() => Text(U8());

        internal RoutingId Rid()
        {
            var length = U8();
            if (length == 0)
                throw new InvalidDataException();
            return RoutingId.From(Bytes(length));
        }

        private string Text(int length)
        {
            if (length == 0)
                throw new InvalidDataException();
            var value = new UTF8Encoding(false, true).GetString(Bytes(length));
            if (value.Contains('\0'))
                throw new InvalidDataException();
            return value;
        }

        private void Require(int count)
        {
            if (count < 0 || source.Length - Offset < count)
                throw new InvalidDataException();
        }
    }
}

/// <summary>
/// Runs the operations that arrive for one Spot one after another, in arrival order. Each one
/// receives what the one before it left, so an unfinished activation passes along the operations
/// that joined it.
/// </summary>
internal sealed class ZLinkInstanceSpotOperationGate<T>
    where T : class
{
    private readonly ConcurrentDictionary<string, Task<T?>> _last = new(StringComparer.Ordinal);

    /// <summary>The turn of what arrived last for the Spot, or null when all turns ended.</summary>
    internal Task? Last(string spotId) => _last.GetValueOrDefault(spotId);

    /// <summary>
    /// Takes the next turn at once. The returned function runs the operation, which reports its own
    /// failure, and then <paramref name="settle"/> if nothing arrived behind it. An arrival after
    /// that decision starts from nothing.
    /// </summary>
    internal Func<Func<T?, ValueTask<T?>>, Task> Enter(string spotId, Func<T, ValueTask> settle)
    {
        var turn = new TaskCompletionSource<T?>(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<T?>? before;
        do before = _last.GetValueOrDefault(spotId);
        while (
            before is null
                ? !_last.TryAdd(spotId, turn.Task)
                : !_last.TryUpdate(spotId, turn.Task, before)
        );
        return RunAsync;

        async Task RunAsync(Func<T?, ValueTask<T?>> operation)
        {
            var left = await operation(before is null ? null : await before.ConfigureAwait(false))
                .ConfigureAwait(false);
            try
            {
                if (
                    _last.TryRemove(new KeyValuePair<string, Task<T?>>(spotId, turn.Task))
                    && left is not null
                )
                    await settle(left).ConfigureAwait(false);
            }
            finally
            {
                turn.SetResult(left);
            }
        }
    }

    /// <summary>
    /// Lets what arrives from now on start from nothing, once <paramref name="previous"/> has
    /// ended. The caller still holds its turn.
    /// </summary>
    internal void StartOverAfter(string spotId, Task previous)
    {
        var turn = new TaskCompletionSource<T?>(TaskCreationOptions.RunContinuationsAsynchronously);
        while (!_last.TryUpdate(spotId, turn.Task, _last[spotId])) { }
        _ = ReleaseAsync();

        async Task ReleaseAsync()
        {
            await previous.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            _last.TryRemove(new KeyValuePair<string, Task<T?>>(spotId, turn.Task));
            turn.SetResult(null);
        }
    }
}

internal sealed class ZLinkInstanceSpotActivationTarget(
    IZLinkLocationRepository authorityStore,
    ZLinkSpotNodeCatalog catalog,
    IZLinkBackendSpotNode node,
    ZLinkSpotNodeRegistration registration,
    // Read when an activation runs: a host without an owner lease builds the
    // target before the lease is claimed (location runtime §5).
    Func<ZLinkLocationOwnerToken> owner,
    ZLinkMessageFlowTracer? flow = null,
    TimeProvider? timeProvider = null,
    CancellationToken stopping = default
) : IInstanceSpotActivationTarget
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private const int AuthorityScanPageSize = 128;
    private readonly ZLinkInstanceSpotOperationGate<Activation> operationGate = new();
    private readonly ZLinkInstanceSpotReservations reservations = new(authorityStore, owner);
    private readonly ZLinkInstanceSpotMonitoring monitoring = new();

    public IInstanceSpotTurn Enter(string spotId) =>
        new Turn(operationGate.Enter(spotId, static activation => activation.OpenAsync()));

    public Task? Entering(string spotId) => operationGate.Last(spotId);

    internal Func<Task>? BeforeActivationReplacement { get; set; }

    /// <summary>Returns null for an operation that this activation has already received.</summary>
    public ValueTask<InstanceSpotActivationTerminal?> ActivateAsync(
        InstanceSpotActivationOperation operation,
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        CancellationToken cancellationToken,
        IInstanceSpotTurn? turn = null
    )
    {
        var entered = (Turn)(turn ?? Enter(operation.Target.TargetSpotId));
        var operationKey =
            $"{operation.Target.TargetSpotId}\0{operation.SourceNodeRid.ToHex()}\0"
            + $"{operation.SourceNodeGeneration:x16}"
            + $"{operation.OperationId.High:x16}{operation.OperationId.Low:x16}";
        return new ValueTask<InstanceSpotActivationTerminal?>(
            monitoring.ObserveAsync(
                operationKey,
                operation.Target.MeshName,
                operation.Target.StableType,
                PendingBytes(metadata, payload),
                () => DispatchAsync(),
                operation,
                payload,
                flow
            )
        );

        async Task<InstanceSpotActivationTerminal?> DispatchAsync()
        {
            using var arrival = new Arrival(operation, metadata, payload, _time, cancellationToken);
            if (operation.IsRequest)
                arrival.StartDeadline();
            // Runs beside the operations before this one, so its turn only takes the result.
            arrival.CheckSource(AcceptSourceAsync(arrival));
            // The turn can outlast the operation, for example while a failed activation cleans up.
            entered.Run(activation => ProcessAsync(arrival, activation));
            var admitted = await arrival.Answer.ConfigureAwait(false);
            return admitted is null ? null : await admitted.ConfigureAwait(false);
        }
    }

    // Once preparation begins, the factory's failure is terminal for all waiting requests.
    internal sealed class MaterializationFailure(Exception cause) : Exception(cause.Message, cause);

    private sealed class Turn(Func<Func<Activation?, ValueTask<Activation?>>, Task> run)
        : IInstanceSpotTurn
    {
        private Func<Func<Activation?, ValueTask<Activation?>>, Task>? _run = run;

        internal void Run(Func<Activation?, ValueTask<Activation?>> operation) =>
            _ = Interlocked.Exchange(ref _run, null)?.Invoke(operation);

        // An operation that never started passes on what the one before it left.
        public void Dispose() => Run(ValueTask.FromResult);
    }

    internal ZLinkInstanceSpotOperationSnapshot MonitoringSnapshot(string stableType) =>
        monitoring.Snapshot(stableType);

    private static ulong PendingBytes(
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload
    )
    {
        var bytes = checked((ulong)(metadata?.CalculateSize() ?? 0));
        foreach (var part in payload)
            bytes = checked(bytes + (ulong)part.Length);
        return bytes;
    }

    // Returns the activation whose queue the last operation that joined it opens.
    private async ValueTask<Activation?> ProcessAsync(Arrival arrival, Activation? activation)
    {
        try
        {
            if (activation is null)
                return await StartAsync(arrival).ConfigureAwait(false);
            await JoinAsync(arrival, activation).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            arrival.Fail(error);
        }
        return activation;
    }

    // Location runtime §7.1: what arrives during an activation enters its queue in arrival order,
    // or fails with it. The authority is not read again.
    private async ValueTask JoinAsync(Arrival arrival, Activation activation)
    {
        if (!activation.TryReceive(arrival.Operation))
        {
            arrival.Drop();
            return;
        }
        activation.ThrowIfFailed();
        ValidateTarget(arrival.Operation);
        if (arrival.Operation.Target.StableType != activation.StableType)
            throw TypeMismatch(arrival.Operation);
        // The queue opens after this operation, so its deadline bounds what it waits for.
        arrival.StartDeadline();
        var requestSource = await arrival.SourceAsync().ConfigureAwait(false);
        await arrival.TakeAsync().ConfigureAwait(false);
        await AdmitAsync(
                arrival,
                activation.Spot,
                requestSource,
                activation.Ready.AuthorityOwnerGeneration,
                checked((ulong)activation.Ready.OwnerLeaseGeneration)
            )
            .ConfigureAwait(false);
    }

    private void EnsureActivationOpen()
    {
        if (!catalog.Runtime.IsOwnerAdmissionOpen)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "Instance Spot owner admission is closed."
            );
    }

    private async ValueTask<Activation?> StartAsync(Arrival arrival)
    {
        var operation = arrival.Operation;
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(operation.Target.TargetSpotId);
        ZLinkAuthorityReadResult read;
        try
        {
            EnsureActivationOpen();
            read = await authorityStore
                .ReadAuthorityAsync(key, arrival.Ended)
                .ConfigureAwait(false);
        }
        catch (Exception error)
            when (!arrival.Ended.IsCancellationRequested
                && ZLinkStoreLocationResolvers.IsStoreCommunicationFailure(error)
                && registration.InstanceSpotFactories.ContainsKey(operation.Target.StableType)
            )
        {
            // Location runtime §5: while the Location Store is unreachable, a Ready local
            // Instance Spot keeps serving admitted peers using its verified authority fence.
            var readyLocal = await catalog
                .TryGetReadyInstanceActivationAsync(
                    operation.Target.TargetSpotId,
                    operation.Target.StableType
                )
                .ConfigureAwait(false);
            if (
                readyLocal is null
                || readyLocal.NodeRid != node.RoutingId
                || node.MeshStatus().LifecycleGeneration != operation.Target.TargetNodeGeneration
                || !readyLocal.TryGetReadyAuthorityFence(
                    out var readyAuthorityOwnerGeneration,
                    out var readyOwnerLeaseGeneration
                )
            )
            {
                if (
                    operation.IsRequest
                    && error is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.Unavailable }
                )
                    throw new MaterializationFailure(error);
                throw;
            }
            ValidateTarget(operation);
            var sourceWait = arrival.SourceAsync();
            if (!sourceWait.IsCompleted)
                catalog.ReadyFallbackWaitingForSource?.Invoke();
            var localSource = await sourceWait.ConfigureAwait(false);
            await arrival.TakeAsync().ConfigureAwait(false);
            if (
                readyLocal.NodeRid != node.RoutingId
                || node.MeshStatus().LifecycleGeneration != operation.Target.TargetNodeGeneration
                || readyLocal.HasAnyBarrier
                || catalog.Runtime.CheckLocationExecutionTerm(readyLocal.ExecutionTerm)
                    != ZLinkObjectExecutionStatus.Allowed
                || !readyLocal.IsLocationExecutionAllowed
                || !readyLocal.TryGetReadyAuthorityFence(
                    out readyAuthorityOwnerGeneration,
                    out readyOwnerLeaseGeneration
                )
            )
                throw;
            await AdmitAsync(
                    arrival,
                    readyLocal,
                    localSource,
                    readyAuthorityOwnerGeneration,
                    readyOwnerLeaseGeneration
                )
                .ConfigureAwait(false);
            return null;
        }
        ValidateTarget(operation);
        if (!registration.InstanceSpotFactories.ContainsKey(operation.Target.StableType))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.TypeMismatch,
                $"Instance Spot type '{operation.Target.StableType}' is not registered."
            );

        var snapshot = (read as ZLinkAuthorityReadResult.Found)?.Snapshot;
        var owned = snapshot is null ? null : ReadOwnAuthority(snapshot);
        // One-way activation deadline applies only to the activation, not to
        // admission against an already-Ready owner (spec §5).
        if (owned is null)
            arrival.StartDeadline();
        var requestSource = await arrival.SourceAsync().ConfigureAwait(false);
        var spot = owned is null
            ? null
            : await FindReadyAsync(operation, owned, snapshot!).ConfigureAwait(false);
        if (catalog.Runtime.DrainAdmission.IsShuttingDown)
        {
            if (snapshot is not null)
            {
                if (
                    snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.InstanceSpot
                    || snapshot.Allocation.StableType != operation.Target.StableType
                )
                    throw TypeMismatch(operation);
                var token = owner();
                if (
                    snapshot.OwnerId != token.OwnerId
                    || snapshot.OwnerLeaseGeneration != token.LeaseGeneration
                )
                    throw ReserveFailure(operation, new ZLinkObjectReserveResult.Conflict(read));
            }
            if (snapshot is null && operation.IsRequest)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "Instance Spot creation admission is closed on this host."
                )
                {
                    FrameworkFailureCode = (int)Pb.FrameworkErrorCode.RouteNotConnected,
                };
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "Instance Spot activation is closed on this host."
            );
        }
        if (owned is not null)
        {
            if (spot is not null)
            {
                await arrival.TakeAsync().ConfigureAwait(false);
                await AdmitAsync(
                        arrival,
                        spot,
                        requestSource,
                        snapshot!.AuthorityOwnerGeneration,
                        checked((ulong)snapshot.OwnerLeaseGeneration)
                    )
                    .ConfigureAwait(false);
                return null;
            }
            if (owned.State == ZLinkInstanceSpotAuthorityState.Closing)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Instance Spot '{operation.Target.TargetSpotId}' is closing.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                )
                {
                    FrameworkFailureCode = (int)Pb.FrameworkErrorCode.SpotMoving,
                };
        }

        arrival.StartDeadline();
        if (!arrival.BeginActivation())
            return null;
        var activation = new Activation(catalog, operation);
        var work = ActivateAsync(activation, arrival, key, requestSource);
        try
        {
            // A factory can ignore its cancellation, so the end of the operation does not wait.
            await Task.WhenAny(work, arrival.Decision).ConfigureAwait(false);
            if (arrival.Decision.IsCompletedSuccessfully && arrival.Decision.Result is { } ended)
                ExceptionDispatchInfo.Throw(ended);
            await work.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            if (BeforeActivationReplacement is { } before)
                await before().ConfigureAwait(false);
            operationGate.StartOverAfter(operation.Target.TargetSpotId, work);
            activation.Fail(error);
            arrival.Fail(error);
        }
        return activation;
    }

    // Null when no created Instance Spot of this node run holds the authority.
    private ZLinkInstanceSpotAuthorityPayload? ReadOwnAuthority(ZLinkAuthoritySnapshot snapshot)
    {
        var lifecycleGeneration = node.MeshStatus().LifecycleGeneration;
        return
            snapshot.Allocation.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
            && snapshot.Allocation.State == ZLinkPlacementAllocationState.Active
            && snapshot.Allocation.Descriptor.Rid == node.RoutingId
            && snapshot.Allocation.DescriptorLifecycleGeneration == lifecycleGeneration
            && ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                snapshot.Payload.Span,
                out var authority
            )
            && authority.NodeRid == node.RoutingId
            && authority.NodeGeneration == lifecycleGeneration
            ? authority
            : null;
    }

    private async ValueTask<ZLinkSpotActivation?> FindReadyAsync(
        InstanceSpotActivationOperation operation,
        ZLinkInstanceSpotAuthorityPayload authority,
        ZLinkAuthoritySnapshot snapshot
    )
    {
        if (authority.StableType != operation.Target.StableType)
            throw TypeMismatch(operation);
        return await catalog
            .TryGetInstanceActivationAsync(
                authority.SpotId,
                authority.StableType,
                // Ready Instance intent belongs to the owner queue; Close
                // transfers accepted messages to its current incarnation.
                authority.State == ZLinkInstanceSpotAuthorityState.Ready
                    ? null
                    : snapshot.ObjectGeneration
            )
            .ConfigureAwait(false);
    }

    // Leaves a published Spot whose closed queue starts with the message that activated it, or
    // nothing at all.
    private async Task ActivateAsync(
        Activation activation,
        Arrival first,
        ZLinkAuthorityKey key,
        ZLinkServiceWireCodec.RequestSourceFence requestSource
    )
    {
        var operation = first.Operation;
        // Hold the accepted cold activation through Ready settlement and publication.
        using var admission = catalog.Runtime.DrainAdmission.EnterSpotAdmission();
        using var stop = catalog.Runtime.CreateSourceStopDeadline(stopping);
        var creationTerm = catalog.Runtime.CurrentLocationExecutionTerm;
        var createdAttempt = catalog.Runtime.CurrentLocationAttemptNumber;
        EnsureActivationOpen();
        var reserve = await reservations
            .ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.InstanceSpot,
                    key,
                    operation.Target.StableType,
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey(
                        operation.Target.MeshName,
                        operation.Target.TargetNodeRid
                    ),
                    operation.Target.TargetNodeGeneration,
                    owner(),
                    EncodeAuthority(operation, ZLinkInstanceSpotAuthorityState.Creating),
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.InstanceSpot,
                            operation.Target.StableType,
                            1
                        )
                    )
                ),
                first.Ended
            )
            .ConfigureAwait(false);
        if (reserve is not ZLinkObjectReserveResult.Reserved { Reservation: var reservation })
        {
            if (reserve is ZLinkObjectReserveResult.TypeMismatch)
                ZLinkRuntimeMetrics.RecordInstanceSpotClaimConflict(
                    operation.Target.MeshName,
                    operation.Target.StableType,
                    "spot_type"
                );
            throw ReserveFailure(operation, reserve);
        }

        PreparedReservedSpot? prepared = null;
        byte[] readyPayload;
        try
        {
            prepared = await catalog
                .PrepareInstanceReservedAsync(
                    operation.Target.StableType,
                    operation.Target.TargetSpotId,
                    reservation.ObjectGeneration,
                    reservation.AuthorityOwnerGeneration,
                    first.Ended
                )
                .ConfigureAwait(false);
            prepared.Activation.SetExecutionIncarnation(creationTerm, createdAttempt);
            if (
                catalog.Runtime.CheckLocationExecutionTerm(creationTerm)
                != ZLinkObjectExecutionStatus.Allowed
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Instance Spot '{operation.Target.TargetSpotId}' execution right changed before Ready write."
                );
            readyPayload = EncodeAuthority(operation, ZLinkInstanceSpotAuthorityState.Ready);
            // The end of the operation and the Ready submission exclude each other.
            await first.TakeAsync().ConfigureAwait(false);
            if (
                catalog.Runtime.CheckLocationExecutionTerm(creationTerm)
                != ZLinkObjectExecutionStatus.Allowed
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Instance Spot '{operation.Target.TargetSpotId}' execution right changed before Ready write."
                );
        }
        catch (Exception error)
        {
            if (prepared is not null)
                await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
            await reservations.ReleaseAsync(reservation).ConfigureAwait(false);
            if (operation.IsRequest && prepared is null && error is not OperationCanceledException)
                throw new MaterializationFailure(error);
            throw;
        }

        ZLinkAuthoritySnapshot? ready = null;
        ExceptionDispatchInfo? failure = null;
        try
        {
            ready = (
                await authorityStore
                    .CommitAsync(
                        reservation,
                        readyPayload,
                        DateTimeOffset.FromUnixTimeMilliseconds(
                            checked((long)operation.DeadlineUnixMs)
                        ),
                        stop.Token
                    )
                    .ConfigureAwait(false) as ZLinkObjectCommitResult.Committed
            )?.Snapshot;
        }
        catch (Exception exception)
        {
            failure = ExceptionDispatchInfo.Capture(exception);
        }
        if (ready is not null)
        {
            await PublishAsync(ready).ConfigureAwait(false);
            return;
        }

        await catalog
            .Runtime.SettleCreationAsync(
                authorityStore,
                reservation,
                new ZLinkCreationOperationId(
                    operation.SourceNodeRid,
                    operation.SourceNodeGeneration,
                    operation.OperationId.High,
                    operation.OperationId.Low
                ),
                async outcome =>
                {
                    ready = outcome?.Committed;
                    if (ready is null)
                        await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
                    else
                        await PublishAsync(ready).ConfigureAwait(false);
                }
            )
            .ConfigureAwait(false);
        if (ready is not null)
            return;
        failure?.Throw();
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Instance Spot '{operation.Target.TargetSpotId}' Ready commit conflicted.",
            ZLinkRetryAdvice.RetryAfterBackoff
        );

        async ValueTask PublishAsync(ZLinkAuthoritySnapshot committed)
        {
            // Spot messaging §9: an expired or stopped owner refuses the message as ShuttingDown.
            if (
                !await catalog
                    .PublishReservedAsync(prepared, operation.Target.StableType, committed)
                    .ConfigureAwait(false)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    $"The owner of Instance Spot '{operation.Target.TargetSpotId}' ended before "
                        + "it opened."
                );
            activation.Publish(prepared, committed);
            try
            {
                activation.FirstMessage = await AdmitAsync(
                        first,
                        prepared.Activation,
                        requestSource,
                        committed.AuthorityOwnerGeneration,
                        checked((ulong)committed.OwnerLeaseGeneration)
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
            {
                // The Spot is Ready, so a refused message is a failure of this operation only.
                first.Fail(error);
            }
        }
    }

    private static async ValueTask<Task<InstanceSpotActivationTerminal>> AdmitAsync(
        Arrival arrival,
        ZLinkSpotActivation spot,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        var operation = arrival.Operation;
        var terminal = await spot.AdmitDurableActivationAsync(
                operation.OperationId,
                operation.SourceNodeRid,
                operation.SourceSpotId,
                requestSource,
                operation.Target.TargetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                arrival.Payload,
                arrival.Metadata,
                operation.IsRequest,
                CancellationToken.None,
                operation
            )
            .ConfigureAwait(false);
        arrival.Admit(terminal);
        return terminal;
    }

    private ValueTask<ZLinkServiceWireCodec.RequestSourceFence> AcceptSourceAsync(
        Arrival arrival
    ) =>
        ZLinkRequestSourceFenceResolver.AcceptOrUnavailableAsync(
            node,
            arrival.Operation.SourceNodeRid,
            arrival.Operation.SourceNodeGeneration,
            arrival.Ended
        );

    /// <summary>
    /// Asks again for the reservations whose removal is not confirmed yet (Location runtime §7.1).
    /// </summary>
    internal void OnOwnerLeaseRenewed(ZLinkOwnerLeaseRenewal renewal)
    {
        if (reservations.HasUnsettled)
            catalog.Runtime.TryRunDetached(
                "instance-reservation-release",
                _ => reservations.SettleAsync()
            );
    }

    /// <summary>
    /// Releases what an ended node left in Creating (Location runtime §6.1). Its first message ended
    /// with that node, so nothing continues the creation.
    /// </summary>
    internal async ValueTask ReleaseEndedCreationsAsync(CancellationToken cancellationToken)
    {
        ZLinkAuthorityScanCursor? cursor = null;
        do
        {
            var scan = await authorityStore
                .ListAuthoritiesAsync(
                    ZLinkAuthorityKeyCodec.Prefix(ZLinkAuthorityKeyKind.Spot),
                    cursor,
                    AuthorityScanPageSize,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (scan is ZLinkAuthorityScanResult.ScanExpired)
            {
                cursor = null;
                continue;
            }

            var page = ((ZLinkAuthorityScanResult.Page)scan).Value;
            foreach (var entry in page.Items)
            {
                try
                {
                    await ReleaseEndedCreationAsync(entry, cancellationToken).ConfigureAwait(false);
                }
                catch (ZLinkFrameworkException error)
                    when (error.Kind == ZLinkFrameworkErrorKind.DataLost)
                {
                    ZLinkLocationStoreFailure.ObserveDataLost(entry.Key, error);
                }
            }
            cursor = page.NextCursor;
        } while (cursor is not null);
    }

    private async ValueTask ReleaseEndedCreationAsync(
        ZLinkAuthorityEntry entry,
        CancellationToken cancellationToken
    )
    {
        var snapshot = entry.Snapshot;
        if (snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.InstanceSpot)
            return;
        if (
            !ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                snapshot.Payload.Span,
                out var authority
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                "The Instance Spot authority payload is invalid."
            );
        if (
            authority.State == ZLinkInstanceSpotAuthorityState.Creating
            && snapshot.ReservedCreation is not null
            && (
                authority.NodeRid != node.RoutingId
                || authority.NodeGeneration != node.MeshStatus().LifecycleGeneration
            )
        )
            await authorityStore
                .ReleaseEndedReservationAsync(
                    entry.Key,
                    snapshot.StoreVersion,
                    cancellationToken: cancellationToken
                )
                .ConfigureAwait(false);
    }

    private byte[] EncodeAuthority(
        InstanceSpotActivationOperation operation,
        ZLinkInstanceSpotAuthorityState state
    )
    {
        var ownerToken = owner();
        return ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
            new(
                state,
                operation.Target.TargetSpotId,
                operation.Target.StableType,
                operation.Target.MeshName,
                node.RoutingId,
                node.MeshStatus().LifecycleGeneration,
                ownerToken.OwnerId,
                checked((ulong)ownerToken.LeaseGeneration)
            )
        );
    }

    private void ValidateTarget(InstanceSpotActivationOperation operation)
    {
        var status = node.MeshStatus();
        if (
            operation.Target.TargetNodeRid != node.RoutingId
            || operation.Target.TargetNodeGeneration != status.LifecycleGeneration
            || !string.Equals(
                operation.Target.MeshName,
                registration.SpotNodeName,
                StringComparison.Ordinal
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "The Instance Spot activation target descriptor is stale."
            );
    }

    private static ZLinkFrameworkException TypeMismatch(
        InstanceSpotActivationOperation operation
    ) =>
        new(
            ZLinkFrameworkErrorKind.TypeMismatch,
            $"Instance Spot '{operation.Target.TargetSpotId}' has another stable type."
        );

    private static Exception ReserveFailure(
        InstanceSpotActivationOperation operation,
        ZLinkObjectReserveResult result
    ) =>
        result switch
        {
            ZLinkObjectReserveResult.TypeMismatch => TypeMismatch(operation),
            ZLinkObjectReserveResult.PlacementCapacityExhausted => new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The Instance Spot target has no remaining capacity.",
                ZLinkRetryAdvice.RetryAfterBackoff
            )
            {
                FrameworkFailureCode = (int)Pb.FrameworkErrorCode.RouteNotConnected,
            },
            ZLinkObjectReserveResult.Conflict or ZLinkObjectReserveResult.AlreadyExists =>
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Instance Spot '{operation.Target.TargetSpotId}' activation conflicted.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                )
                {
                    FrameworkFailureCode = (int)Pb.FrameworkErrorCode.SpotMoving,
                },
            _ => new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Instance Spot '{operation.Target.TargetSpotId}' activation failed.",
                ZLinkRetryAdvice.RetryAfterBackoff
            ),
        };

    /// <summary>
    /// One operation that arrived without a Ready route. Its message is taken for admission or it
    /// ends by deadline or cancellation, whichever comes first.
    /// </summary>
    private sealed class Arrival : IDisposable
    {
        private readonly TimeProvider _time;
        private readonly CancellationTokenSource _ended = new();

        // Cancellation before Reserve answers directly. Once the first turn owns
        // the answer, it publishes the replacement before releasing the caller.
        private int _activationOwnsAnswer;
        private readonly TaskCompletionSource<Exception?> _decision = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource<Task<InstanceSpotActivationTerminal>?> _answer = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly CancellationTokenRegistration _cancellation;
        private Task<ZLinkServiceWireCodec.RequestSourceFence> _source = null!;
        private ITimer? _deadline;

        internal Arrival(
            InstanceSpotActivationOperation operation,
            Pb.MetadataFrame? metadata,
            IReadOnlyList<ReadOnlyMemory<byte>> payload,
            TimeProvider time,
            CancellationToken cancellationToken
        )
        {
            Operation = operation;
            Metadata = metadata;
            Payload = payload;
            Ended = _ended.Token;
            _time = time;
            _cancellation = cancellationToken.UnsafeRegister(
                static (state, token) =>
                    ((Arrival)state!).End(new OperationCanceledException(token), afterTaken: true),
                this
            );
        }

        internal InstanceSpotActivationOperation Operation { get; }
        internal Pb.MetadataFrame? Metadata { get; }
        internal IReadOnlyList<ReadOnlyMemory<byte>> Payload { get; }

        /// <summary>Cancelled when the operation ends, also after its message was taken.</summary>
        internal CancellationToken Ended { get; }

        internal bool BeginActivation() =>
            Interlocked.CompareExchange(ref _activationOwnsAnswer, 1, 0) == 0;

        // Null means the message was taken. Otherwise the caller ended first.
        internal Task<Exception?> Decision => _decision.Task;

        /// <summary>The result of the admitted message, or null for a dropped one.</summary>
        internal Task<Task<InstanceSpotActivationTerminal>?> Answer => _answer.Task;

        internal void StartDeadline()
        {
            if (_deadline is not null || _decision.Task.IsCompleted)
                return;
            var remaining =
                DateTimeOffset.FromUnixTimeMilliseconds(checked((long)Operation.DeadlineUnixMs))
                - _time.GetUtcNow();
            if (remaining <= TimeSpan.Zero)
                Expire();
            else
                _deadline = _time.CreateTimer(
                    static state => ((Arrival)state!).Expire(),
                    this,
                    remaining,
                    Timeout.InfiniteTimeSpan
                );
        }

        internal void CheckSource(ValueTask<ZLinkServiceWireCodec.RequestSourceFence> check)
        {
            _source = check.AsTask();
            Observe(_source);
        }

        /// <summary>The accepted source, or the end of the operation if that comes first.</summary>
        internal async ValueTask<ZLinkServiceWireCodec.RequestSourceFence> SourceAsync()
        {
            await Task.WhenAny(_source, _decision.Task).ConfigureAwait(false);
            if (!_source.IsCompleted)
                _ = await _answer.Task.ConfigureAwait(false);
            return await _source.ConfigureAwait(false);
        }

        /// <summary>Takes the message, or fails with the end that came first.</summary>
        internal async ValueTask TakeAsync()
        {
            if (!_decision.TrySetResult(null) && await Decision.ConfigureAwait(false) is { } end)
                ExceptionDispatchInfo.Throw(end);
        }

        internal void Admit(Task<InstanceSpotActivationTerminal> terminal)
        {
            // Nobody else observes the result once the operation has ended.
            if (!_answer.TrySetResult(terminal))
                Observe(terminal);
        }

        private static void Observe(Task task) =>
            _ = task.ContinueWith(
                static ended => _ = ended.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted
                    | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );

        internal void Drop() => _answer.TrySetResult(null);

        internal void Fail(Exception failure) => _answer.TrySetException(failure);

        private void Expire() =>
            End(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    "Instance Spot activation deadline expired."
                ),
                // A request still answers its caller. The message itself goes on.
                afterTaken: Operation.IsRequest
            );

        private void End(Exception failure, bool afterTaken)
        {
            var direct = Interlocked.CompareExchange(ref _activationOwnsAnswer, -1, 0) != 1;
            if (_decision.TrySetResult(failure))
            {
                if (direct)
                    _answer.TrySetException(failure);
            }
            else if (afterTaken && _decision.Task.Result is null)
                _answer.TrySetException(failure);
            else
                return;
            _ended.Cancel();
        }

        public void Dispose()
        {
            _cancellation.Dispose();
            _deadline?.Dispose();
        }
    }

    /// <summary>One activation of a Spot, from its first message until its queue opens.</summary>
    private sealed class Activation(
        ZLinkSpotNodeCatalog catalog,
        InstanceSpotActivationOperation first
    )
    {
        private readonly HashSet<(RoutingId, ulong, MeshOperationId)> _received = [Identity(first)];
        private Exception? _failure;
        private PreparedReservedSpot? _spot;

        internal string StableType { get; } = first.Target.StableType;
        internal ZLinkSpotActivation Spot => _spot!.Activation;
        internal ZLinkAuthoritySnapshot Ready { get; private set; } = null!;
        internal Task FirstMessage { get; set; } = Task.CompletedTask;

        // §7.1: the source incarnation and the operation ID tell a repeated operation. Its content
        // is not compared.
        internal bool TryReceive(InstanceSpotActivationOperation operation) =>
            _received.Add(Identity(operation));

        internal void Publish(PreparedReservedSpot spot, ZLinkAuthoritySnapshot ready)
        {
            _spot = spot;
            Ready = ready;
        }

        internal void Fail(Exception error) =>
            _failure =
                error is OperationCanceledException
                    ? new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        $"The activation of Instance Spot '{first.Target.TargetSpotId}' was cancelled.",
                        ZLinkRetryAdvice.RetryAfterBackoff,
                        error
                    )
                    : error;

        internal void ThrowIfFailed()
        {
            if (_failure is not null)
                ExceptionDispatchInfo.Throw(_failure);
        }

        internal ValueTask OpenAsync() =>
            _failure is null
                ? catalog.OpenInstanceAsync(_spot!, FirstMessage)
                : ValueTask.CompletedTask;

        private static (RoutingId, ulong, MeshOperationId) Identity(
            InstanceSpotActivationOperation operation
        ) => (operation.SourceNodeRid, operation.SourceNodeGeneration, operation.OperationId);
    }
}
