using Google.Protobuf;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed record ZLinkActorCreationCompletion(
    ActorCreateResult Result,
    string ActorId,
    ulong ObjectGeneration
);

internal static class ZLinkActorCreationTerminalCodec
{
    internal static byte[] Encode(ActorCreateOperationTerminal terminal)
    {
        var record = new Pb.CreationOperationTerminalV2
        {
            TerminalResult = ZLinkServiceWireCodec.ToWireRequestResult(terminal.Result),
        };
        if (terminal.FailureCode != Pb.FrameworkErrorCode.Unspecified)
            record.FailureCode = terminal.FailureCode;

        if (terminal.Completion is { } completion)
            record.Creation = ToWireCompletion(completion);

        if (terminal.Reply is { } reply)
        {
            record.PayloadDescriptor = reply.Descriptor;
            record.Payload = reply.Bytes;
        }

        return Encode(record);
    }

    internal static byte[] Encode(Pb.CreationOperationTerminalV2 record)
    {
        if (ServiceWireValidator.Validate(record) is not null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Actor creation terminal is invalid."
            );
        return record.ToByteArray();
    }

    internal static bool TryDecode(
        ReadOnlyMemory<byte> envelope,
        out Pb.CreationOperationTerminalV2 terminal
    )
    {
        terminal = null!;
        if (envelope.Length > ServiceWireValidator.BOUNDS.creationTerminalEnvelopeBytes)
            return false;

        try
        {
            terminal = Pb.CreationOperationTerminalV2.Parser.ParseFrom(envelope.Span);
        }
        catch (InvalidProtocolBufferException)
        {
            return false;
        }
        return ServiceWireValidator.Validate(terminal) is null;
    }

    internal static Pb.CreationOperationTerminalV2 DecodeRetained(
        ZLinkCreationTerminalRecord record,
        string actorId
    )
    {
        if (TryDecode(record.TerminalEnvelope, out var terminal))
            return terminal;

        var error = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DataLost,
            $"The retained creation terminal for Actor '{actorId}' is invalid.",
            ZLinkRetryAdvice.DoNotRetry
        );
        ZLinkLocationStoreFailure.ObserveDataLost(
            ZLinkProviderLocationRepository.TerminalKey(record.Operation).Value,
            error,
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId).Value
        );
        throw error;
    }

    internal static RequestResult Result(Pb.CreationOperationTerminalV2 terminal) =>
        ZLinkServiceWireCodec.FromWireRequestResult(terminal.TerminalResult);

    internal static Pb.FrameworkErrorCode FailureCode(Pb.CreationOperationTerminalV2 terminal) =>
        terminal.HasFailureCode ? terminal.FailureCode : Pb.FrameworkErrorCode.Unspecified;

    internal static Pb.ActorCreateTerminal ToWireCompletion(ActorCreateCompletion completion) =>
        completion.Result switch
        {
            ActorCreateResult.Existing => new()
            {
                Case1 = new()
                {
                    ActorId = completion.Actor.ActorId,
                    ActorObjectGeneration = completion.Actor.ObjectGeneration,
                },
            },
            ActorCreateResult.Created => new()
            {
                Case2 = new()
                {
                    ActorId = completion.Actor.ActorId,
                    ActorObjectGeneration = completion.Actor.ObjectGeneration,
                },
            },
            ActorCreateResult.Rejected => new()
            {
                Case3 = new()
                {
                    ActorId = completion.Actor.ActorId,
                    ActorObjectGeneration = completion.Actor.ObjectGeneration,
                },
            },
            _ => throw new ArgumentOutOfRangeException(nameof(completion)),
        };

    internal static ZLinkActorCreationCompletion? ProjectCompletion(Pb.ActorCreateTerminal? wire) =>
        wire switch
        {
            { Case1: { } existing } => new(
                ActorCreateResult.Existing,
                existing.ActorId,
                existing.ActorObjectGeneration
            ),
            { Case2: { } created } => new(
                ActorCreateResult.Created,
                created.ActorId,
                created.ActorObjectGeneration
            ),
            { Case3: { } rejected } => new(
                ActorCreateResult.Rejected,
                rejected.ActorId,
                rejected.ActorObjectGeneration
            ),
            _ => null,
        };
}
