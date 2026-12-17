using static Zlink.Framework.Runtime.Service.ZLinkServiceWireCodec;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

internal static class ServiceWireIngressTestDecoders
{
    internal static bool TryDecodeLiveness(
        ReadOnlySpan<byte> bytes,
        out LivenessRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (TryProjectLiveness(wire, out record))
            return true;
        error = DecodeError.UnknownCommand;
        return false;
    }

    internal static bool TryDecodeActorCreateOperation(
        ReadOnlySpan<byte> bytes,
        out ActorCreateOperationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.ActorCreate is not { } body)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectActorCreateOperation(body);
        return true;
    }

    internal static bool TryDecodeUserSpotOperation(
        ReadOnlySpan<byte> bytes,
        out UserSpotOperationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.UserSpotCreate is null && wire.UserSpotClose is null)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectUserSpotOperation(wire);
        return true;
    }

    internal static bool TryDecodeReplyRelayAck(
        ReadOnlySpan<byte> bytes,
        out ReplyRelayAckRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.ReplyRelayAck is not { } ack)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectReplyRelayAck(ack);
        return true;
    }

    internal static bool TryDecodeRelocationPrepare(
        ReadOnlySpan<byte> bytes,
        out RelocationPrepareRecord record,
        out DecodeError error
    ) => TryDecodeRelocationPrepare(bytes, 1, out record, out error);

    internal static bool TryDecodeRelocationPrepare(
        ReadOnlySpan<byte> bytes,
        int frameCount,
        out RelocationPrepareRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, frameCount, out var wire, out error))
            return false;
        if (wire.RelocationPrepare is not { } prepare)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationPrepare(prepare);
        return true;
    }

    internal static bool TryDecodeRelocationReady(
        ReadOnlySpan<byte> bytes,
        out RelocationReadyRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
        {
            if (wire?.CommandCase == Pb.ServiceRecord.CommandOneofCase.None)
                error = DecodeError.UnknownCommand;
            return false;
        }
        if (wire.RelocationReady is not { } ready)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationReady(ready);
        return true;
    }

    internal static bool TryDecodeRelocationFailed(
        ReadOnlySpan<byte> bytes,
        out RelocationFailedRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.RelocationFailed is not { } failed)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationFailed(failed);
        return true;
    }

    internal static bool TryDecodeRelocationData(
        IReadOnlyList<ReadOnlyMemory<byte>> frames,
        out RelocationDataRecord record,
        out DecodeError error
    )
    {
        record = null!;
        error = DecodeError.InvalidField;
        if (
            frames.Count == 0
            || !TryDecodeServiceRecord(
                frames[0].Span,
                frames.Count,
                out var wire,
                out error,
                frames.Count == 2 ? frames[1].Length : null
            )
        )
            return false;
        if (wire.RelocationData is not { } data)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationData(data, frames.Count == 2 ? frames[1] : null, frames[0]);
        return true;
    }

    internal static bool TryDecodeRelocationCutover(
        ReadOnlySpan<byte> bytes,
        out RelocationCutoverRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.RelocationCutover is not { } cutover)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationCutover(cutover);
        return true;
    }

    internal static bool TryDecodeRelocationState(
        ReadOnlySpan<byte> bytes,
        out RelocationStateRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.RelocationState is not { } state)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationState(state);
        return true;
    }

    internal static bool TryDecodeSessionRelocationSeal(
        ReadOnlySpan<byte> bytes,
        out SessionRelocationSealRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.SessionRelocationSeal is not { } body)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectSessionRelocationSeal(body);
        return true;
    }

    internal static bool TryDecodeSessionRelocationSealed(
        ReadOnlySpan<byte> bytes,
        out SessionRelocationSealedRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.SessionRelocationSealed is not { } body)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectSessionRelocationSealed(body);
        return true;
    }

    internal static bool TryDecodeSessionRelocationRoute(
        ReadOnlySpan<byte> bytes,
        out SessionRelocationRouteRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.SessionRelocationRoute is not { } body)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if (!TryProjectSessionRelocationRoute(body, out record))
        {
            error = DecodeError.InvalidField;
            return false;
        }
        return true;
    }
}
