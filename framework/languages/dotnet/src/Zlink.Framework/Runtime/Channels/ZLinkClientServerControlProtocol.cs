using System.Diagnostics.CodeAnalysis;
using Google.Protobuf;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Channels;

internal static class ZLinkClientServerControlProtocol
{
    internal sealed record Hello(
        string ChannelName,
        string SecurityIdentity,
        uint NormalizedEffectiveMaxMessageBytes
    );

    internal sealed record Admission(
        string ChannelName,
        RoutingId ServerRid,
        ulong LifecycleGeneration,
        ulong DescriptorRevision,
        int Weight,
        ZLinkFrameworkRuntimeState State,
        string SecurityIdentity,
        uint NormalizedEffectiveMaxMessageBytes,
        string AdvertisedEndpoint
    );

    internal static Message EncodeHello(Hello hello) =>
        Encode(
            new Pb.ServiceRecord
            {
                Hello = new()
                {
                    WireMajor = ServiceWireValidator.CONSTANTS.wireMajor,
                    Admission = new()
                    {
                        Case2 = new()
                        {
                            ClientServer = new()
                            {
                                Case1 = new()
                                {
                                    ChannelName = hello.ChannelName,
                                    Direction = Pb.ClientServerDirection.ClientToServer,
                                    SecurityIdentity = ToWireSecurityIdentity(
                                        hello.SecurityIdentity
                                    ),
                                    NormalizedEffectiveMaxMessageBytes =
                                        hello.NormalizedEffectiveMaxMessageBytes,
                                },
                            },
                        },
                    },
                },
            }
        );

    internal static Message EncodeAdmission(Admission admission) =>
        Encode(new Pb.ServiceRecord { Admit = new() { Admission = ToWireAdmission(admission) } });

    internal static Message EncodeUpdate(Admission admission) =>
        Encode(new Pb.ServiceRecord { Update = new() { Admission = ToWireAdmission(admission) } });

    internal static Message EncodeLivenessProbe(ulong probeId) =>
        Encode(new Pb.ServiceRecord { LivenessProbe = new() { ProbeId = probeId } });

    internal static Message EncodeLivenessAck(ulong probeId) =>
        Encode(new Pb.ServiceRecord { LivenessAck = new() { ProbeId = probeId } });

    internal static Message EncodeReject(Pb.RejectReason reason) =>
        Encode(new Pb.ServiceRecord { Reject = new() { Reason = reason } });

    private static Message Encode(Pb.ServiceRecord record)
    {
        if (
            ServiceWireValidator.Validate(record, new ValidatorContext { FrameCount = 1 }) is
            { } error
        )
            throw new ArgumentException(
                $"Invalid ClientServer control record at {error.Field} ({error.Rule})."
            );

        var encoded = Message.Allocate(record.CalculateSize());
        try
        {
            record.WriteTo(encoded.AsSpan());
            return encoded;
        }
        catch
        {
            encoded.Dispose();
            throw;
        }
    }

    private static Pb.ServiceAdmission ToWireAdmission(Admission value) =>
        new()
        {
            Case2 = new()
            {
                ClientServer = new()
                {
                    Case2 = new()
                    {
                        ChannelName = value.ChannelName,
                        Direction = Pb.ClientServerDirection.ClientToServer,
                        ServerRid = ByteString.CopyFrom(value.ServerRid.ToBytes()),
                        LifecycleGeneration = value.LifecycleGeneration,
                        DescriptorRevision = value.DescriptorRevision,
                        Weight = checked((uint)value.Weight),
                        RuntimeState = value.State switch
                        {
                            ZLinkFrameworkRuntimeState.Preparing => Pb.RuntimeState.Preparing,
                            ZLinkFrameworkRuntimeState.Serving => Pb.RuntimeState.Serving,
                            ZLinkFrameworkRuntimeState.Relocating
                            or ZLinkFrameworkRuntimeState.Draining => Pb.RuntimeState.Draining,
                            ZLinkFrameworkRuntimeState.Stopped => Pb.RuntimeState.Stopped,
                            ZLinkFrameworkRuntimeState.Error => Pb.RuntimeState.Error,
                            _ => throw new ArgumentOutOfRangeException(nameof(value)),
                        },
                        SecurityIdentity = ToWireSecurityIdentity(value.SecurityIdentity),
                        NormalizedEffectiveMaxMessageBytes =
                            value.NormalizedEffectiveMaxMessageBytes,
                        AdvertisedEndpoint = value.AdvertisedEndpoint,
                    },
                },
            },
        };

    internal static bool TryDecodeRecord(
        IReadOnlyList<Message> parts,
        [NotNullWhen(true)] out Pb.ServiceRecord? record
    )
    {
        record = null;
        if (
            parts.Count == 0
            || parts[0].Size is 0 or > ServiceWireValidator.BOUNDS.descriptorEnvelopeBytes
        )
            return false;
        return ZLinkServiceWireCodec.TryDecodeServiceRecord(
            parts[0].AsReadOnlySpan(),
            parts.Count,
            out record,
            out _,
            discardUnknownFields: true
        );
    }

    internal static Hello? ReadHello(Pb.ServiceRecord? record) =>
        record?.Hello?.Admission?.Case2?.ClientServer?.Case1 is { } value
            ? new Hello(
                value.ChannelName,
                value.SecurityIdentity,
                value.NormalizedEffectiveMaxMessageBytes
            )
            : null;

    internal static Admission? ReadAdmission(Pb.ServiceAdmission? admission)
    {
        if (admission?.Case2?.ClientServer?.Case2 is not { } value)
            return null;
        return new Admission(
            value.ChannelName,
            RoutingId.From(value.ServerRid.Span),
            value.LifecycleGeneration,
            value.DescriptorRevision,
            checked((int)value.Weight),
            value.RuntimeState switch
            {
                Pb.RuntimeState.Preparing => ZLinkFrameworkRuntimeState.Preparing,
                Pb.RuntimeState.Serving => ZLinkFrameworkRuntimeState.Serving,
                Pb.RuntimeState.Draining => ZLinkFrameworkRuntimeState.Draining,
                Pb.RuntimeState.Stopped => ZLinkFrameworkRuntimeState.Stopped,
                Pb.RuntimeState.Error => ZLinkFrameworkRuntimeState.Error,
                _ => throw new InvalidDataException("Invalid ClientServer runtime state."),
            },
            value.SecurityIdentity,
            value.NormalizedEffectiveMaxMessageBytes,
            ZLinkEndpointNotation.Normalize(value.AdvertisedEndpoint)
        );
    }

    internal static bool SecurityIdentityMatches(string expected, string actual) =>
        string.Equals(expected, actual, StringComparison.Ordinal)
        || (
            string.Equals(
                expected,
                ZLinkTransportSecurityIdentity.Plaintext,
                StringComparison.Ordinal
            )
            && string.Equals(
                actual,
                ZLinkServiceSecurityIdentity.Plaintext,
                StringComparison.Ordinal
            )
        );

    private static string ToWireSecurityIdentity(string identity) =>
        ZLinkTransportSecurityIdentity.ToAdmissionIdentity(identity);

    internal static uint NormalizeMaximumMessageBytes(long configured) =>
        configured <= 0
            ? ZLinkServiceRuntimeRules.MaximumCompleteMessageBytes
            : checked(
                (uint)Math.Min(configured, ZLinkServiceRuntimeRules.MaximumCompleteMessageBytes)
            );
}
