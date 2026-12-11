using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed record ZLinkActorCreationTerminal(
    RequestResult Result,
    ServiceWireConstants.FrameworkErrorCode FailureCode,
    ZLinkActorCreationCompletion? Completion,
    IReadOnlyList<ReadOnlyMemory<byte>>? ReplyParts
);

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
        {
            record.Creation = completion.Result switch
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
                _ => throw new ArgumentOutOfRangeException(nameof(terminal)),
            };
        }

        if (terminal.ReplyParts is { Count: > 0 } reply)
        {
            if (reply.Count < 2)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Actor creation reply envelope is incomplete."
                );
            var header = ZLinkEnvelopeCodec.DecodeHeader(reply[0].Span, validateFlow: true);
            record.PayloadDescriptor = new()
            {
                PacketName = string.IsNullOrEmpty(header.MessageName)
                    ? ZLinkApplicationPayloadEnvelopeCodec.CreationPacketName
                    : header.MessageName,
                ContentType = header.ContentType,
            };
            record.Payload = UnsafeByteOperations.UnsafeWrap(reply[1]);
        }

        if (record.CalculateSize() > ServiceWireValidator.BOUNDS.creationTerminalEnvelopeBytes
            || ServiceWireValidator.Validate(record) is not null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Actor creation terminal is invalid."
            );
        return record.ToByteArray();
    }

    internal static bool TryDecode(
        ReadOnlyMemory<byte> envelope,
        ZLinkCodecRegistryBuilder codecs,
        out ZLinkActorCreationTerminal terminal
    )
    {
        terminal = null!;
        if (envelope.Length > ServiceWireValidator.BOUNDS.creationTerminalEnvelopeBytes)
            return false;

        Pb.CreationOperationTerminalV2 record;
        try
        {
            record = Pb.CreationOperationTerminalV2.Parser.ParseFrom(envelope.Span);
        }
        catch (InvalidProtocolBufferException)
        {
            return false;
        }
        if (ServiceWireValidator.Validate(record) is not null)
            return false;

        ZLinkActorCreationCompletion? completion = record.Creation?.SelectedCaseCase switch
        {
            Pb.ActorCreateTerminal.SelectedCaseOneofCase.Case1 => new(
                ActorCreateResult.Existing, record.Creation.Case1.ActorId,
                record.Creation.Case1.ActorObjectGeneration
            ),
            Pb.ActorCreateTerminal.SelectedCaseOneofCase.Case2 => new(
                ActorCreateResult.Created, record.Creation.Case2.ActorId,
                record.Creation.Case2.ActorObjectGeneration
            ),
            Pb.ActorCreateTerminal.SelectedCaseOneofCase.Case3 => new(
                ActorCreateResult.Rejected, string.Empty, 0
            ),
            _ => null,
        };

        IReadOnlyList<ReadOnlyMemory<byte>>? reply = null;
        if (record.PayloadDescriptor is { } descriptor)
        {
            using var raw = Message.From(record.Payload.Span);
            var message = ZLinkMessage.FromEnvelopePayload(descriptor.ContentType, raw, codecs);
            var parts = ZLinkEnvelopeCodec.EncodeParts(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Response,
                    descriptor.PacketName,
                    string.Empty,
                    descriptor.ContentType,
                    "0",
                    null,
                    null,
                    null,
                    null
                ),
                message,
                typeof(ZLinkMessage),
                codecs
            );
            try
            {
                reply = parts
                    .Select(static part => (ReadOnlyMemory<byte>)part.AsReadOnlyMemory().ToArray())
                    .ToArray();
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
        }

        terminal = new(
            (RequestResult)((int)record.TerminalResult - 1),
            record.HasFailureCode
                ? (ServiceWireConstants.FrameworkErrorCode)((int)record.FailureCode - 1)
                : ServiceWireConstants.FrameworkErrorCode.None,
            completion,
            reply
        );
        return true;
    }
}
