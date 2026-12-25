using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using System.Security.Cryptography;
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
    ulong OwnerLeaseGeneration,
    ZLinkInstanceSpotActivationRecoveryPointer? ActivationRecovery
);

internal sealed record ZLinkInstanceSpotActivationRecoveryPointer(
    string Reference,
    byte[] Sha256,
    uint EncodedSize,
    ulong InboxSequence,
    ulong ReplayCursor
);

internal static class ZLinkInstanceSpotAuthorityPayloadCodec
{
    internal static byte[] Encode(ZLinkInstanceSpotAuthorityPayload payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        if (
            payload.ActivationRecovery is not null
            && payload.State != ZLinkInstanceSpotAuthorityState.Ready
        )
            throw new ArgumentOutOfRangeException(nameof(payload));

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
        if (payload.ActivationRecovery is { } recovery)
        {
            if (
                recovery.Sha256.Length != SHA256.HashSizeInBytes
                || recovery.EncodedSize
                    > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes
                || recovery.InboxSequence == 0
                || recovery.ReplayCursor > recovery.InboxSequence
            )
                throw new ArgumentOutOfRangeException(nameof(payload));
            var recoveryBody = new Writer();
            recoveryBody.Text16(recovery.Reference);
            recoveryBody.U8(SHA256.HashSizeInBytes);
            recoveryBody.Bytes(recovery.Sha256);
            recoveryBody.U32(recovery.EncodedSize);
            recoveryBody.NonZeroU64(recovery.InboxSequence);
            recoveryBody.U64(recovery.ReplayCursor);
            body.U8(1);
            body.U32(checked((uint)recoveryBody.Count));
            body.Bytes(recoveryBody.WrittenSpan);
        }
        else
        {
            body.U8(0);
            body.U32(0);
        }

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
            if (body.U8() != 0 || body.U32() != 0)
                return false;
            var hasRecovery = body.U8();
            var recoveryBody = body.Slice(checked((int)body.U32()));
            ZLinkInstanceSpotActivationRecoveryPointer? recovery = null;
            if (hasRecovery == 1)
            {
                if (state != ZLinkInstanceSpotAuthorityState.Ready)
                    return false;
                var reference = recoveryBody.Text16();
                var digestLength = recoveryBody.U8();
                if (digestLength != SHA256.HashSizeInBytes)
                    return false;
                var sha256 = recoveryBody.Bytes(digestLength).ToArray();
                var encodedSize = recoveryBody.U32();
                var inboxSequence = recoveryBody.NonZeroU64();
                var replayCursor = recoveryBody.U64();
                if (
                    encodedSize > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes
                    || replayCursor > inboxSequence
                )
                    return false;
                recovery = new ZLinkInstanceSpotActivationRecoveryPointer(
                    reference,
                    sha256,
                    encodedSize,
                    inboxSequence,
                    replayCursor
                );
            }
            else if (hasRecovery != 0 || !recoveryBody.End)
            {
                return false;
            }
            if (!recoveryBody.End || !body.End)
                return false;
            payload = new ZLinkInstanceSpotAuthorityPayload(
                state,
                spotId,
                stableType,
                meshName,
                nodeRid,
                nodeGeneration,
                ownerId,
                ownerLeaseGeneration,
                recovery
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

        internal void U64(ulong value)
        {
            Span<byte> bytes = stackalloc byte[8];
            BinaryPrimitives.WriteUInt64BigEndian(bytes, value);
            stream.Write(bytes);
        }

        internal void NonZeroU64(ulong value)
        {
            if (value == 0)
                throw new ArgumentOutOfRangeException(nameof(value));
            U64(value);
        }

        internal void Text8(string value)
        {
            var bytes = TextBytes(value, byte.MaxValue);
            U8(checked((byte)bytes.Length));
            Bytes(bytes);
        }

        internal void Text16(string value)
        {
            var bytes = TextBytes(value, ushort.MaxValue);
            U16(checked((ushort)bytes.Length));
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

        internal ulong U64()
        {
            Require(8);
            var value = BinaryPrimitives.ReadUInt64BigEndian(source[Offset..]);
            Offset += 8;
            return value;
        }

        internal ulong NonZeroU64()
        {
            var value = U64();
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

        internal string Text16() => Text(U16());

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

internal sealed class ZLinkInstanceSpotOperationGate<T>
{
    private readonly ConcurrentDictionary<string, Lazy<Task<T>>> pending = new(
        StringComparer.Ordinal
    );

    internal async Task<T> RunAsync(
        string operationKey,
        Func<Task<T>> operation,
        Func<T, Task<T>>? join = null,
        Func<T, Task?>? unfinished = null
    )
    {
        var candidate = new Lazy<Task<T>>(operation, LazyThreadSafetyMode.ExecutionAndPublication);
        var selected = pending.GetOrAdd(operationKey, candidate);
        if (join is not null && !ReferenceEquals(selected, candidate))
        {
            while (true)
            {
                var previous = selected;
                var next = new Lazy<Task<T>>(
                    async () =>
                        await join(await previous.Value.ConfigureAwait(false))
                            .ConfigureAwait(false),
                    LazyThreadSafetyMode.ExecutionAndPublication
                );
                // Only a participant appends admission work; the creator owns Reserve.
                if (pending.TryUpdate(operationKey, next, previous))
                {
                    selected = next;
                    break;
                }
                selected = pending.GetOrAdd(operationKey, candidate);
                if (ReferenceEquals(selected, candidate))
                    break;
            }
        }
        Task? work = null;
        try
        {
            var result = await selected.Value.ConfigureAwait(false);
            work = unfinished?.Invoke(result);
            return result;
        }
        finally
        {
            // What comes while the work still runs joins behind it.
            if (work is null or { IsCompleted: true })
                Remove();
            else
                _ = work.ContinueWith(
                    _ => Remove(),
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
        }

        void Remove() =>
            pending.TryRemove(new KeyValuePair<string, Lazy<Task<T>>>(operationKey, selected));
    }
}

internal sealed class ZLinkInstanceSpotActivationTarget(
    IZLinkLocationRepository authorityStore,
    IZLinkRelocationRepository relocationStore,
    ZLinkSpotNodeCatalog catalog,
    IZLinkBackendSpotNode node,
    ZLinkSpotNodeRegistration registration,
    // Read when an activation runs: a host without an owner lease builds the
    // target before the lease is claimed (location runtime §5).
    Func<ZLinkLocationOwnerToken> owner,
    ZLinkMessageFlowTracer? flow = null,
    TimeProvider? timeProvider = null
) : IInstanceSpotActivationTarget
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private const int RecoveryScanPageSize = 128;
    private static readonly TimeSpan RecoveryRetention = TimeSpan.FromHours(24);
    private readonly ZLinkInstanceSpotOperationGate<ActivationTurn> operationGate = new();
    private readonly ZLinkInstanceSpotMonitoring monitoring = new();

    public ValueTask<InstanceSpotActivationTerminal> ActivateAsync(
        InstanceSpotActivationOperation operation,
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        CancellationToken cancellationToken
    )
    {
        var operationKey =
            $"{operation.Target.TargetSpotId}\0"
            + $"{operation.OperationId.High:x16}{operation.OperationId.Low:x16}";
        return new ValueTask<InstanceSpotActivationTerminal>(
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

        async Task<InstanceSpotActivationTerminal> DispatchAsync()
        {
            var turn = await EnterAsync(operation, false, metadata, payload, cancellationToken)
                .ConfigureAwait(false);
            return await turn.Answer.ConfigureAwait(false);
        }
    }

    // One message's turn in the gate of its Spot ID. The answer is its own. The messages behind
    // it share the failure of the activation that they joined (Spot messaging §4.2), and wait for
    // work that this message or one ahead of it left running.
    private sealed class ActivationTurn
    {
        internal Task<InstanceSpotActivationTerminal> Answer = null!;
        internal Exception? ActivationFailure;
        internal Task? Unfinished;

        // The authority is reserved and the Spot is not open yet.
        internal bool Activating;

        // The deadline or the cancellation of this message came, whatever the activation did.
        internal bool Ended;
    }

    private Task<ActivationTurn> EnterAsync(
        InstanceSpotActivationOperation operation,
        bool onReadyRoute,
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        CancellationToken cancellationToken
    )
    {
        return operationGate.RunAsync(
            operation.Target.TargetSpotId,
            () => TakeTurnAsync(null),
            TakeTurnAsync,
            static turn => turn.Unfinished
        );

        async Task<ActivationTurn> TakeTurnAsync(ActivationTurn? previous)
        {
            var turn = new ActivationTurn
            {
                ActivationFailure = previous?.ActivationFailure,
                Unfinished = previous?.Unfinished,
            };
            try
            {
                if (turn.ActivationFailure is { } joined)
                    turn.Answer = Task.FromException<InstanceSpotActivationTerminal>(joined);
                else
                    turn.Answer = operation.IsRequest
                        ? await RunBeforeDeadlineAsync(
                                turn,
                                deadlineToken => RunAsync(turn, deadlineToken),
                                operation.DeadlineUnixMs,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                        : await RunAsync(turn, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                // Messages that followed a Close came before any activation: none joined another.
                if (turn is { Activating: true, Ended: false } && !onReadyRoute)
                    turn.ActivationFailure = error;
                turn.Answer = Task.FromException<InstanceSpotActivationTerminal>(error);
            }
            return turn;
        }

        async Task<Task<InstanceSpotActivationTerminal>> RunAsync(
            ActivationTurn turn,
            CancellationToken token
        )
        {
            if (turn.Unfinished is { IsCompleted: false } unfinished)
            {
                if (operation.IsRequest)
                    await EndAsync(unfinished).ConfigureAwait(false);
                else
                    await RunBeforeDeadlineAsync(
                            turn,
                            _ => EndAsync(unfinished),
                            operation.DeadlineUnixMs,
                            token
                        )
                        .ConfigureAwait(false);
                token.ThrowIfCancellationRequested();
            }
            return await ActivateCoreAsync(operation, onReadyRoute, metadata, payload, turn, token)
                .ConfigureAwait(false);
        }

        static async Task<bool> EndAsync(Task work)
        {
            await work.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return true;
        }
    }

    private async Task<T> RunBeforeDeadlineAsync<T>(
        ActivationTurn turn,
        Func<CancellationToken, Task<T>> action,
        ulong deadlineUnixMs,
        CancellationToken cancellationToken
    )
    {
        var deadlineAt = DateTimeOffset.FromUnixTimeMilliseconds(checked((long)deadlineUnixMs));
        var remaining = deadlineAt - _time.GetUtcNow();
        using var timeout = new CancellationTokenSource(
            remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero,
            _time
        );
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            timeout.Token
        );
        if (remaining <= TimeSpan.Zero)
            deadline.Cancel();
        Task<T>? work = null;
        try
        {
            deadline.Token.ThrowIfCancellationRequested();
            work = action(deadline.Token);
            return await work.WaitAsync(deadline.Token).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            if (work is { IsCompleted: false })
                turn.Unfinished = work;
            // The Store can refuse a commit for its deadline before the timer runs.
            turn.Ended = deadline.IsCancellationRequested || _time.GetUtcNow() >= deadlineAt;
            if (
                error is OperationCanceledException
                && !cancellationToken.IsCancellationRequested
                && deadline.IsCancellationRequested
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    "Instance Spot activation deadline expired.",
                    innerException: error
                );
            throw;
        }
    }

    public Task<InstanceSpotActivationTerminal?>? FollowClose(
        InstanceSpotActivationOperation operation,
        bool instanceIntent,
        Pb.MetadataFrame? metadata,
        Func<IReadOnlyList<ReadOnlyMemory<byte>>> copyPayload,
        CancellationToken cancellationToken
    )
    {
        // Decided once, at arrival, from what this node's own Close knows: a message that came
        // before the release belongs to the next incarnation, however long it then waits.
        if (catalog.FindUnreleasedClose(operation.Target.TargetSpotId) is not { } closing)
            return null;
        if (!instanceIntent)
            return Task.FromResult(
                closing is { HasCommittedClose: true, HasCompletedClose: false }
                    ? new InstanceSpotActivationTerminal(
                        RequestResult.NotFound,
                        Pb.FrameworkErrorCode.SpotRouteNotFound,
                        []
                    )
                    : null
            );

        // The gate of this Spot ID is entered before the first await, so messages keep their
        // arrival order with each other and with cold activations.
        var entered = EnterAsync(
            operation with
            {
                Target = operation.Target with
                {
                    MeshName = registration.SpotNodeName,
                    StableType = closing.StableType,
                },
            },
            true,
            metadata,
            copyPayload(),
            cancellationToken
        );
        catalog.CloseFollowed?.Invoke();
        return AnswerAsync();

        async Task<InstanceSpotActivationTerminal?> AnswerAsync()
        {
            var turn = await entered.ConfigureAwait(false);
            return ReferenceEquals(turn.Answer, OwnedElsewhere)
                ? null
                : await turn.Answer.ConfigureAwait(false);
        }
    }

    // A message on a Ready route ends as a stale route: another owner holds the authority.
    private static readonly Task<InstanceSpotActivationTerminal> OwnedElsewhere =
        new TaskCompletionSource<InstanceSpotActivationTerminal>().Task;

    // The incarnation refuses before admission once step 3 of its Close decided to release it.
    private static bool IsRefusedByClose(Task<InstanceSpotActivationTerminal> admitted) =>
        admitted.IsFaulted
        && admitted.Exception.InnerException
            is ZLinkFrameworkException
            {
                FrameworkFailureCode: (int)Pb.FrameworkErrorCode.SpotMoving
            };

    // The Instance Spot authority that this node's lifecycle owns as an active object.
    private ZLinkInstanceSpotAuthorityPayload? OwnedActive(ZLinkAuthoritySnapshot snapshot)
    {
        var generation = node.MeshStatus().LifecycleGeneration;
        return
            snapshot.Allocation.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
            && snapshot.Allocation.State == ZLinkPlacementAllocationState.Active
            && snapshot.Allocation.Descriptor.Rid == node.RoutingId
            && snapshot.Allocation.DescriptorLifecycleGeneration == generation
            && ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                snapshot.Payload.Span,
                out var payload
            )
            && payload.NodeRid == node.RoutingId
            && payload.NodeGeneration == generation
            ? payload
            : null;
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

    private async Task<Task<InstanceSpotActivationTerminal>> ActivateCoreAsync(
        InstanceSpotActivationOperation operation,
        bool onReadyRoute,
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        ActivationTurn turn,
        CancellationToken cancellationToken
    )
    {
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(operation.Target.TargetSpotId);
        ZLinkServiceWireCodec.RequestSourceFence? acceptedSource = null;
        // A message on a Ready route is here because its Spot closes.
        var followsClose = onReadyRoute;
        string? versionWithoutClose = null;
        while (true)
        {
            var read = await authorityStore
                .ReadAuthorityAsync(key, cancellationToken)
                .ConfigureAwait(false);
            // An activation that this node has not finished is not another owner.
            if (
                onReadyRoute
                && read is ZLinkAuthorityReadResult.Found { Snapshot: var current }
                && OwnedActive(current) is null
                && (
                    current.Allocation.State != ZLinkPlacementAllocationState.Reserved
                    || current.Allocation.Descriptor.Rid != node.RoutingId
                )
            )
                return OwnedElsewhere;
            ValidateTarget(operation);
            if (!registration.InstanceSpotFactories.ContainsKey(operation.Target.StableType))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.TypeMismatch,
                    $"Instance Spot type '{operation.Target.StableType}' is not registered."
                );

            acceptedSource ??= await ZLinkRequestSourceFenceResolver
                .AcceptOrUnavailableAsync(
                    node,
                    operation.SourceNodeRid,
                    operation.SourceNodeGeneration,
                    cancellationToken
                )
                .ConfigureAwait(false);
            var requestSource = acceptedSource.Value;

            string? savedReference = null;
            if (
                read is ZLinkAuthorityReadResult.Found saved
                && saved.Snapshot.Allocation.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
                && saved.Snapshot.Allocation.Descriptor.Rid == node.RoutingId
                && saved.Snapshot.Allocation.DescriptorLifecycleGeneration
                    == node.MeshStatus().LifecycleGeneration
            )
            {
                ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                    saved.Snapshot.Payload.Span,
                    out var savedAuthority
                );
                if (OwnedActive(saved.Snapshot) is { } existing)
                {
                    if (existing.StableType != operation.Target.StableType)
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.TypeMismatch,
                            "Instance Spot type does not match."
                        );
                    var activation = await catalog
                        .TryGetInstanceActivationAsync(
                            existing.SpotId,
                            existing.StableType,
                            // Ready Instance intent belongs to the owner queue; Close
                            // transfers accepted messages to its current incarnation.
                            existing.State == ZLinkInstanceSpotAuthorityState.Ready
                                ? null
                                : saved.Snapshot.ObjectGeneration
                        )
                        .ConfigureAwait(false);
                    if (
                        activation is not null
                        && await AdmitMessageAsync(
                                activation,
                                operation,
                                requestSource,
                                saved.Snapshot,
                                metadata,
                                payload,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                            is var admitted
                        && !IsRefusedByClose(admitted)
                    )
                        return admitted;
                    // Spot messaging §7: step 3 of this Close is already decided. The message runs
                    // in the incarnation that follows, so the result of the Close comes first.
                    var close = catalog.FindClose(
                        existing.SpotId,
                        activation?.ObjectGeneration ?? saved.Snapshot.ObjectGeneration
                    );
                    followsClose |= close is not null || activation is not null;
                    if (close is not null)
                    {
                        await close
                            .WaitAsync(cancellationToken)
                            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                        cancellationToken.ThrowIfCancellationRequested();
                        continue;
                    }
                    // The Close can also end between the read and the lookup. The same record
                    // read twice without a Close is the current one, and nothing follows it.
                    if (versionWithoutClose != saved.Snapshot.StoreVersion)
                    {
                        versionWithoutClose = saved.Snapshot.StoreVersion;
                        continue;
                    }
                }

                savedReference =
                    saved.Snapshot.ReservedCreation?.RequestContentReference
                    ?? savedAuthority?.ActivationRecovery?.Reference;
            }

            if (
                followsClose
                && catalog.Runtime.DrainAdmission.DrainOwner
                    is not ZLinkDrainOwner.None
                        and var drain
            )
                throw ZLinkSpotNodeCatalog.ReleasedWithoutReincarnate(drain);

            // One-way activation deadline applies only to recovery and reservation
            // work, not to admission against an already-Ready owner (spec §5).
            return operation.IsRequest
                ? await ActivateColdAsync(
                        operation,
                        key,
                        requestSource,
                        savedReference,
                        metadata,
                        payload,
                        turn,
                        cancellationToken
                    )
                    .ConfigureAwait(false)
                : await RunBeforeDeadlineAsync(
                        turn,
                        deadlineToken =>
                            ActivateColdAsync(
                                operation,
                                key,
                                requestSource,
                                savedReference,
                                metadata,
                                payload,
                                turn,
                                deadlineToken
                            ),
                        operation.DeadlineUnixMs,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
        }
    }

    private async Task<Task<InstanceSpotActivationTerminal>> ActivateColdAsync(
        InstanceSpotActivationOperation operation,
        ZLinkAuthorityKey key,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        string? reference,
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        ActivationTurn turn,
        CancellationToken cancellationToken
    )
    {
        if (reference is not null)
        {
            var root = await relocationStore
                .GetRelocationAsync(reference, cancellationToken)
                .ConfigureAwait(false);
            if (root is not ZLinkRelocationReadResult.Found savedRoot)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DataLost,
                    "Stored Instance activation is missing."
                );
            Pb.InstanceActivationRecoveryV2 prior;
            try
            {
                prior = ZLinkInstanceActivationRecoveryCodec.Decode(savedRoot.Payload.Span);
            }
            catch (Exception error)
                when (error is IOException or InvalidDataException or ArgumentException)
            {
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DataLost,
                    "Stored Instance activation is invalid.",
                    innerException: error
                );
            }
            if (
                prior.Operation.High == operation.OperationId.High
                && prior.Operation.Low == operation.OperationId.Low
                && (
                    prior.TargetMeshName != operation.Target.MeshName
                    || prior.StableType != operation.Target.StableType
                    || prior.TargetDescriptorVersion != operation.Target.DescriptorVersion
                    || prior.DeadlineUnixMs != operation.DeadlineUnixMs
                    || !Equals(
                        prior.Metadata is { Items.Count: > 0 } ? prior.Metadata : null,
                        metadata
                    )
                )
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Instance route does not match the stored activation."
                );
        }

        var envelope = ZLinkInstanceActivationRecoveryCodec.Encode(operation, metadata, payload);
        var envelopeHash = SHA256.HashData(envelope);
        var stored = await relocationStore
            .PutRelocationAsync(envelope, RecoveryRetention, cancellationToken)
            .ConfigureAwait(false);
        var creatingPayload = AuthorityPayload(
            operation,
            ZLinkInstanceSpotAuthorityState.Creating,
            null
        );
        // The stored message is not deleted when the answer is lost: a reservation that was made
        // points at it (§7.1). One that nothing points at ends with its retention.
        var reserving = false;
        ZLinkObjectReserveResult reserve;
        try
        {
            reserve = await authorityStore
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
                        ZLinkInstanceSpotAuthorityPayloadCodec.Encode(creatingPayload),
                        new ZLinkCapacityVector(
                            0,
                            1,
                            new ZLinkSpotTypeCapacityDelta(
                                ZLinkPlacementObjectKind.InstanceSpot,
                                operation.Target.StableType,
                                1
                            )
                        )
                    )
                    {
                        ActivationRecovery = new(stored.Reference, envelopeHash, envelope.Length),
                        OnReserving = () => reserving = true,
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch
        {
            if (!reserving)
            {
                await DeleteStoredMessageAsync().ConfigureAwait(false);
                throw;
            }
            // §10: the Store is read again instead of guessing. The reference is this call's own,
            // so an authority that carries it is the reservation of this call.
            if (
                await FindReservationAsync(key, stored.Reference).ConfigureAwait(false)
                is not { } made
            )
                throw;
            reserve = new ZLinkObjectReserveResult.Reserved(made);
        }
        if (reserve is not ZLinkObjectReserveResult.Reserved { Reservation: var reservation })
        {
            if (reserve is ZLinkObjectReserveResult.TypeMismatch)
                ZLinkRuntimeMetrics.RecordInstanceSpotClaimConflict(
                    operation.Target.MeshName,
                    operation.Target.StableType,
                    "spot_type"
                );
            await DeleteStoredMessageAsync().ConfigureAwait(false);
            throw ReserveFailure(operation, reserve);
        }

        turn.Activating = true;
        PreparedReservedSpot? prepared = null;
        ZLinkInstanceSpotAuthorityPayload readyPayload;
        try
        {
            prepared = await catalog
                .PrepareInstanceReservedAsync(
                    operation.Target.StableType,
                    operation.Target.TargetSpotId,
                    reservation.ObjectGeneration,
                    reservation.AuthorityOwnerGeneration,
                    cancellationToken
                )
                .ConfigureAwait(false);
            readyPayload = AuthorityPayload(
                operation,
                ZLinkInstanceSpotAuthorityState.Ready,
                new ZLinkInstanceSpotActivationRecoveryPointer(
                    stored.Reference,
                    envelopeHash,
                    checked((uint)envelope.Length),
                    1,
                    0
                )
            );
            _ = owner();
        }
        catch
        {
            if (prepared is not null)
                await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
            if (
                await authorityStore
                    .AbortAsync(reservation, CancellationToken.None)
                    .ConfigureAwait(false)
                is ZLinkObjectAbortResult.Aborted
                    or ZLinkObjectAbortResult.AlreadyAborted
            )
                await DeleteStoredMessageAsync().ConfigureAwait(false);
            throw;
        }

        ZLinkObjectCommitResult.Committed? committed = null;
        ExceptionDispatchInfo? failure = null;
        try
        {
            committed =
                await authorityStore
                    .CommitAsync(
                        reservation,
                        ZLinkInstanceSpotAuthorityPayloadCodec.Encode(readyPayload),
                        DateTimeOffset.FromUnixTimeMilliseconds(
                            checked((long)operation.DeadlineUnixMs)
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false) as ZLinkObjectCommitResult.Committed;
        }
        catch (Exception exception)
        {
            failure = ExceptionDispatchInfo.Capture(exception);
        }
        if (committed is not null)
            return await OpenAsync(committed.Snapshot).ConfigureAwait(false);

        Task<InstanceSpotActivationTerminal>? first = null;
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
                ConcludeAsync
            )
            .ConfigureAwait(false);
        if (first is not null)
            return first;
        failure?.Throw();
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Instance Spot '{operation.Target.TargetSpotId}' Ready commit conflicted.",
            ZLinkRetryAdvice.RetryAfterBackoff
        );

        async ValueTask ConcludeAsync(ZLinkCreationSettlement? outcome)
        {
            if (outcome?.Committed is { } ready)
            {
                first = await OpenAsync(ready).ConfigureAwait(false);
                // The request may have left, and then nobody else observes how the message ended.
                _ = first.ContinueWith(
                    static handled => _ = handled.Exception,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted
                        | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
                return;
            }
            await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
            // §7.1: Ready keeps the stored message until it is handled, and a reservation until it
            // is released. It goes only when the Store says that neither can point at it.
            if (outcome is { ReservationStands: false })
                await DeleteStoredMessageAsync().ConfigureAwait(false);
        }

        // Ready is committed: the Spot opens and the stored message becomes its first record.
        async ValueTask<Task<InstanceSpotActivationTerminal>> OpenAsync(
            ZLinkAuthoritySnapshot ready
        )
        {
            await PublishAsync(prepared, operation.Target.StableType, ready).ConfigureAwait(false);
            turn.Activating = false;
            return await AdmitMessageAsync(
                    prepared.Activation,
                    operation,
                    requestSource,
                    ready,
                    metadata,
                    payload,
                    cancellationToken,
                    _ => CompleteAndClearRecoveryAsync(key, ready, readyPayload, stored.Reference)
                )
                .ConfigureAwait(false);
        }

        async ValueTask DeleteStoredMessageAsync() =>
            await relocationStore
                .DeleteRelocationAsync(stored.Reference, CancellationToken.None)
                .ConfigureAwait(false);
    }

    private async ValueTask<ZLinkObjectReservation?> FindReservationAsync(
        ZLinkAuthorityKey key,
        string storedReference
    ) =>
        await authorityStore.ReadAuthorityAsync(key, CancellationToken.None).ConfigureAwait(false)
            is ZLinkAuthorityReadResult.Found
            {
                Snapshot: { ReservedCreation: { } pending } snapshot
            }
        && pending.RequestContentReference == storedReference
            ? Reservation(key, snapshot, pending)
            : null;

    private static ZLinkObjectReservation Reservation(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot snapshot,
        ZLinkReservedObjectCreation pending
    ) =>
        new(
            key,
            snapshot.StoreVersion,
            snapshot.ObjectGeneration,
            snapshot.AuthorityOwnerGeneration,
            pending.ReservationId,
            snapshot.Allocation.Descriptor,
            snapshot.Allocation.DescriptorLifecycleGeneration,
            new ZLinkLocationOwnerToken(snapshot.OwnerId, snapshot.OwnerLeaseGeneration)
        );

    private async ValueTask PublishAsync(
        PreparedReservedSpot prepared,
        string stableType,
        ZLinkAuthoritySnapshot ready
    )
    {
        // Spot messaging §9: an expired or stopped owner refuses the message as ShuttingDown.
        if (!await catalog.PublishReservedAsync(prepared, stableType, ready).ConfigureAwait(false))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                $"The owner of Instance Spot '{prepared.Activation.SpotId}' ended before it opened."
            );
    }

    internal async ValueTask RecoverAsync(CancellationToken cancellationToken)
    {
        ZLinkAuthorityScanCursor? cursor = null;
        do
        {
            var scan = await authorityStore
                .ListAuthoritiesAsync(
                    ZLinkAuthorityKeyCodec.Prefix(ZLinkAuthorityKeyKind.Spot),
                    cursor,
                    RecoveryScanPageSize,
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
                    await RecoverEntryAsync(entry, cancellationToken).ConfigureAwait(false);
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

    private async ValueTask RecoverEntryAsync(
        ZLinkAuthorityEntry entry,
        CancellationToken cancellationToken
    )
    {
        var snapshot = entry.Snapshot;
        var status = node.MeshStatus();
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
            authority.NodeRid != node.RoutingId
            || authority.NodeGeneration != status.LifecycleGeneration
        )
        {
            if (
                authority.State == ZLinkInstanceSpotAuthorityState.Creating
                && snapshot.ReservedCreation is { } pending
                && await authorityStore
                    .ReleaseEndedReservationAsync(
                        entry.Key,
                        snapshot.StoreVersion,
                        cancellationToken: cancellationToken
                    )
                    .ConfigureAwait(false)
            )
                await relocationStore
                    .DeleteRelocationAsync(pending.RequestContentReference, cancellationToken)
                    .ConfigureAwait(false);
            return;
        }

        ZLinkInstanceSpotActivationRecoveryPointer recovery;
        if (authority.State == ZLinkInstanceSpotAuthorityState.Creating)
        {
            if (snapshot.ReservedCreation is not { } pending)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DataLost,
                    $"Instance Spot '{authority.SpotId}' reservation is incomplete."
                );
            recovery = new ZLinkInstanceSpotActivationRecoveryPointer(
                pending.RequestContentReference,
                pending.RequestSha256.ToArray(),
                checked((uint)pending.RequestEncodedSize),
                1,
                0
            );
        }
        else if (authority.ActivationRecovery is { } activationRecovery)
        {
            recovery = activationRecovery;
        }
        else
        {
            return;
        }

        if (recovery.ReplayCursor == recovery.InboxSequence)
        {
            await ClearRecoveryAsync(entry.Key, snapshot, authority, recovery.Reference)
                .ConfigureAwait(false);
            return;
        }
        var root = await relocationStore
            .GetRelocationAsync(recovery.Reference, cancellationToken)
            .ConfigureAwait(false);
        if (
            root is not ZLinkRelocationReadResult.Found found
            || found.Payload.Length != recovery.EncodedSize
            || !SHA256.HashData(found.Payload.Span).AsSpan().SequenceEqual(recovery.Sha256)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                $"Instance Spot '{authority.SpotId}' activation recovery payload is unavailable."
            );
        Pb.InstanceActivationRecoveryV2 record;
        try
        {
            record = ZLinkInstanceActivationRecoveryCodec.Decode(found.Payload.Span);
        }
        catch (Exception error)
            when (error is IOException or InvalidDataException or ArgumentException)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                $"Instance Spot '{authority.SpotId}' activation recovery payload is invalid.",
                innerException: error
            );
        }
        if (
            record.TargetSpotId != authority.SpotId
            || record.StableType != authority.StableType
            || record.TargetMeshName != authority.MeshName
            || RoutingId.From(record.TargetNodeRid.Span) != authority.NodeRid
            || record.TargetNodeGeneration != authority.NodeGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                "The activation recovery root does not match its authority."
            );
        var sourceNodeRid = RoutingId.From(record.SourceNodeRid.Span);
        var requestSource = await ZLinkRequestSourceFenceResolver
            .AcceptOrUnavailableAsync(
                node,
                sourceNodeRid,
                record.SourceNodeGeneration,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (
            record.PayloadDescriptor is not { } descriptor
            || !ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(descriptor)
            || !ZLinkApplicationPayloadEnvelopeCodec.TrySliceMultipartPayload(
                record.Payload.Memory,
                out var payload
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                "The activation recovery application payload is invalid."
            );
        var metadata = record.Metadata;

        var activation = await catalog
            .TryGetInstanceActivationAsync(
                authority.SpotId,
                authority.StableType,
                snapshot.ObjectGeneration
            )
            .ConfigureAwait(false);
        if (activation is null)
        {
            var prepared = await catalog
                .PrepareInstanceReservedAsync(
                    authority.StableType,
                    authority.SpotId,
                    snapshot.ObjectGeneration,
                    snapshot.AuthorityOwnerGeneration,
                    cancellationToken
                )
                .ConfigureAwait(false);
            // Recovery re-materializes the Instance Spot under the activation admission the
            // prepared Spot holds; a failure before publication completes discards it.
            try
            {
                if (authority.State == ZLinkInstanceSpotAuthorityState.Creating)
                {
                    var pending =
                        snapshot.ReservedCreation
                        ?? throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.ProtocolError,
                            $"Instance Spot '{authority.SpotId}' reservation is incomplete."
                        );
                    var readyAuthority = authority with
                    {
                        State = ZLinkInstanceSpotAuthorityState.Ready,
                        ActivationRecovery = recovery,
                    };
                    var reservation = Reservation(entry.Key, snapshot, pending);
                    _ = owner();
                    var committed = await authorityStore
                        .CommitAsync(
                            reservation,
                            ZLinkInstanceSpotAuthorityPayloadCodec.Encode(readyAuthority),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    snapshot = committed switch
                    {
                        ZLinkObjectCommitResult.Committed value => value.Snapshot,
                        ZLinkObjectCommitResult.AlreadyCommitted value => value.Snapshot,
                        _ => throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            $"Instance Spot '{authority.SpotId}' recovery lost its reservation.",
                            ZLinkRetryAdvice.RetryAfterBackoff
                        ),
                    };
                    authority = readyAuthority;
                }
                else if (authority.State != ZLinkInstanceSpotAuthorityState.Ready)
                {
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.ProtocolError,
                        $"Instance Spot '{authority.SpotId}' authority state is invalid."
                    );
                }
                await PublishAsync(prepared, authority.StableType, snapshot).ConfigureAwait(false);
            }
            catch
            {
                await catalog.DiscardReservedAsync(prepared).ConfigureAwait(false);
                throw;
            }
            activation = prepared.Activation;
        }

        var operation = new InstanceSpotActivationOperation(
            new InstanceSpotActivationTarget(
                record.TargetMeshName,
                RoutingId.From(record.TargetNodeRid.Span),
                record.TargetNodeGeneration,
                record.TargetSpotId,
                record.StableType,
                record.TargetDescriptorVersion
            ),
            sourceNodeRid,
            record.SourceNodeGeneration,
            record.SourceSpotId,
            new MeshOperationId(record.Operation.High, record.Operation.Low),
            record.OperationKind == Pb.InstanceOperationKind.Request,
            record.ReplyRoute?.ReplyRouteId ?? 0,
            record.DeadlineUnixMs
        );
        _ = await DispatchFirstMessageAsync(
                activation,
                operation,
                requestSource,
                snapshot,
                metadata,
                payload,
                cancellationToken,
                _ =>
                    CompleteAndClearRecoveryAsync(
                        entry.Key,
                        snapshot,
                        authority,
                        recovery.Reference
                    )
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<InstanceSpotActivationTerminal> DispatchFirstMessageAsync(
        ZLinkSpotActivation activation,
        InstanceSpotActivationOperation operation,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        ZLinkAuthoritySnapshot authority,
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        CancellationToken cancellationToken,
        Func<CancellationToken, ValueTask>? recordTerminal = null
    )
    {
        var terminal = await AdmitMessageAsync(
                activation,
                operation,
                requestSource,
                authority,
                metadata,
                payload,
                cancellationToken,
                recordTerminal
            )
            .ConfigureAwait(false);
        return await terminal.ConfigureAwait(false);
    }

    private ValueTask<Task<InstanceSpotActivationTerminal>> AdmitMessageAsync(
        ZLinkSpotActivation activation,
        InstanceSpotActivationOperation operation,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        ZLinkAuthoritySnapshot authority,
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        CancellationToken cancellationToken,
        Func<CancellationToken, ValueTask>? recordTerminal = null
    ) =>
        activation.AdmitDurableActivationAsync(
            operation.OperationId,
            operation.SourceNodeRid,
            operation.SourceSpotId,
            requestSource,
            operation.Target.TargetNodeGeneration,
            authority.AuthorityOwnerGeneration,
            checked((ulong)authority.OwnerLeaseGeneration),
            payload,
            metadata,
            operation.IsRequest,
            cancellationToken,
            operation,
            recordTerminal
        );

    private async ValueTask CompleteAndClearRecoveryAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot readySnapshot,
        ZLinkInstanceSpotAuthorityPayload readyPayload,
        string recoveryReference
    )
    {
        var recovery =
            readyPayload.ActivationRecovery
            ?? throw new InvalidOperationException(
                "The Ready Instance Spot authority has no activation recovery pointer."
            );
        var advancedPayload = readyPayload with
        {
            ActivationRecovery = recovery with { ReplayCursor = recovery.InboxSequence },
        };
        var completed = await PutReadyAuthorityAsync(
                key,
                readySnapshot,
                advancedPayload,
                "activation completion"
            )
            .ConfigureAwait(false);
        await ClearRecoveryAsync(key, completed, advancedPayload, recoveryReference)
            .ConfigureAwait(false);
    }

    private async ValueTask<ZLinkAuthoritySnapshot> PutReadyAuthorityAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot current,
        ZLinkInstanceSpotAuthorityPayload payload,
        string step
    )
    {
        var result = await authorityStore
            .CompareExchangeAuthorityAsync(
                key,
                current.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    ZLinkInstanceSpotAuthorityPayloadCodec.Encode(payload),
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                ),
                CancellationToken.None
            )
            .ConfigureAwait(false);
        if (result is not ZLinkAuthorityCompareExchangeResult.Stored stored)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Instance Spot '{payload.SpotId}' {step} conflicted.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        await catalog.RecordAuthorityWriteAsync(key, stored.Snapshot).ConfigureAwait(false);
        return stored.Snapshot;
    }

    private async ValueTask ClearRecoveryAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot completedSnapshot,
        ZLinkInstanceSpotAuthorityPayload completedPayload,
        string recoveryReference
    )
    {
        await PutReadyAuthorityAsync(
                key,
                completedSnapshot,
                completedPayload with
                {
                    ActivationRecovery = null,
                },
                "activation recovery release"
            )
            .ConfigureAwait(false);
        await relocationStore
            .DeleteRelocationAsync(recoveryReference, CancellationToken.None)
            .ConfigureAwait(false);
    }

    private ZLinkInstanceSpotAuthorityPayload AuthorityPayload(
        InstanceSpotActivationOperation operation,
        ZLinkInstanceSpotAuthorityState state,
        ZLinkInstanceSpotActivationRecoveryPointer? activationRecovery
    )
    {
        var ownerToken = owner();
        return new(
            state,
            operation.Target.TargetSpotId,
            operation.Target.StableType,
            operation.Target.MeshName,
            node.RoutingId,
            node.MeshStatus().LifecycleGeneration,
            ownerToken.OwnerId,
            checked((ulong)ownerToken.LeaseGeneration),
            activationRecovery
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

    private static Exception ReserveFailure(
        InstanceSpotActivationOperation operation,
        ZLinkObjectReserveResult result
    ) =>
        result switch
        {
            ZLinkObjectReserveResult.TypeMismatch => new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.TypeMismatch,
                $"Instance Spot '{operation.Target.TargetSpotId}' has another stable type."
            ),
            ZLinkObjectReserveResult.PlacementCapacityExhausted => new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The Instance Spot target has no remaining capacity.",
                ZLinkRetryAdvice.RetryAfterBackoff
            ),
            _ => new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Instance Spot '{operation.Target.TargetSpotId}' activation conflicted.",
                ZLinkRetryAdvice.RetryAfterBackoff
            ),
        };
}
