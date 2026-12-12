using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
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
            TerminalResult = (Pb.RequestTerminalResult)((int)terminal.Result + 1),
        };
        if (terminal.FailureCode != ServiceWireConstants.FrameworkErrorCode.None)
            record.FailureCode = (Pb.FrameworkErrorCode)((int)terminal.FailureCode + 1);

        if (terminal.Completion is { } completion)
            record.Creation = ToWireCompletion(completion);

        if (terminal.Reply is { } reply)
        {
            record.PayloadDescriptor = reply.Descriptor;
            record.Payload = reply.Bytes;
        }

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

    internal static RequestResult Result(Pb.CreationOperationTerminalV2 terminal) =>
        (RequestResult)((int)terminal.TerminalResult - 1);

    internal static ServiceWireConstants.FrameworkErrorCode FailureCode(Pb.CreationOperationTerminalV2 terminal) =>
        terminal.HasFailureCode
            ? (ServiceWireConstants.FrameworkErrorCode)((int)terminal.FailureCode - 1)
            : ServiceWireConstants.FrameworkErrorCode.None;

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
            ActorCreateResult.Rejected => new() { Case3 = new() },
            _ => throw new ArgumentOutOfRangeException(nameof(completion)),
        };

    internal static ZLinkActorCreationCompletion? ProjectCompletion(Pb.ActorCreateTerminal? wire) =>
        wire switch
        {
            { Case1: { } existing } => new(
                ActorCreateResult.Existing, existing.ActorId, existing.ActorObjectGeneration
            ),
            { Case2: { } created } => new(
                ActorCreateResult.Created, created.ActorId, created.ActorObjectGeneration
            ),
            { Case3: not null } => new(ActorCreateResult.Rejected, string.Empty, 0),
            _ => null,
        };
}
