using System.Text.Json;
using Google.Protobuf;
using Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ServiceWireV1ProtoTests
{
    public static IEnumerable<object[]> RawProtobufVectors()
    {
        var goldenPath = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/service-decoder-fixtures-v2.json"
        );
        foreach (
            var file in Directory.EnumerateFiles(
                Path.GetDirectoryName(goldenPath)!, "*-v2.json"
            ).Order(StringComparer.Ordinal)
        )
        {
            using var fixture = JsonDocument.Parse(File.ReadAllText(file));
            foreach (var section in new[] { "canonical", "reject" })
            {
                if (!fixture.RootElement.TryGetProperty(section, out var cases))
                    continue;
                foreach (var vector in cases.EnumerateArray())
                {
                    if (!vector.TryGetProperty("framesHex", out var frames))
                        continue;
                    var parseRejection = section == "reject";
                    if (parseRejection && vector.GetProperty("layer").GetString() != "parse")
                        continue;
                    yield return
                    [
                        vector.GetProperty("name").GetString()!,
                        vector.GetProperty("message").GetString()!,
                        frames[0].GetString()!,
                        parseRejection,
                    ];
                }
            }
        }
    }

    [Theory]
    [MemberData(nameof(RawProtobufVectors))]
    public void Generated_message_conforms_at_the_protobuf_boundary(
        string vectorName,
        string messageType,
        string hex,
        bool parseRejection
    )
    {
        MessageParser parser = messageType switch
        {
            nameof(ServiceRecord) => ServiceRecord.Parser,
            nameof(CreationOperationTerminalV2) => CreationOperationTerminalV2.Parser,
            nameof(DescriptorExtension) => DescriptorExtension.Parser,
            nameof(RelocationRecordHeader) => RelocationRecordHeader.Parser,
            nameof(RelocationTimerRegistration) => RelocationTimerRegistration.Parser,
            nameof(SortedText8Vector) => SortedText8Vector.Parser,
            _ => throw new InvalidDataException($"Unknown protobuf type for {vectorName}: {messageType}"),
        };
        var encoded = Convert.FromHexString(hex);
        if (parseRejection)
        {
            Assert.Throws<InvalidProtocolBufferException>(() => parser.ParseFrom(encoded.AsSpan()));
            return;
        }

        var message = parser.ParseFrom(encoded.AsSpan());
        Assert.Equal(encoded.Length, message.CalculateSize());
        Assert.Equal(encoded, message.ToByteArray());
    }
}
