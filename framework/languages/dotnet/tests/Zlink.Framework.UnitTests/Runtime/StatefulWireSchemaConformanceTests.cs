using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;
using System.Text.Json;
using Google.Protobuf;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class StatefulWireSchemaConformanceTests
{
    [Theory]
    [InlineData(21)]
    [InlineData(22)]
    [InlineData(24)]
    [InlineData(25)]
    public void Runtime_decodes_shared_schema_headers_and_rejects_private_layouts(int commandId)
    {
        foreach (var vector in ReadCanonical())
        {
            var wire = Pb.ServiceRecord.Parser.ParseFrom(vector.Header);
            if ((int)wire.CommandCase != commandId)
                continue;
            Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(
                vector.Header, 2, out var parsed, out var error, vector.PayloadLength
            ), error.ToString());
            var record = ZLinkServiceWireCodec.ProjectStateful(parsed, "mesh");
            Assert.Equal((WireCommand)commandId, record.Command);
            Assert.Equal(new MeshOperationId(2, 3), record.OperationId);
            Assert.Equal(commandId is 22 or 25 ? 1UL : 0, record.Correlation);
            Assert.Equal(RoutingId.From("dst"), record.TargetNodeRid);
            Assert.Equal(0, record.MessageFollowHopCount);
            Assert.Equal(vector.Name.Contains("metadata", StringComparison.Ordinal), record.HasMetadata);
            if (commandId < 24)
            {
                Assert.Equal("source", record.SourceSpotId);
                Assert.Equal("target", record.TargetSpotId);
                Assert.Equal(5UL, record.TargetSpotGeneration);
            }
            else
                Assert.Equal(
                    new ActorRef("target", 5, "mesh", RoutingId.From("dst")),
                    record.TargetActor
                );

            Assert.Equal(6UL, record.TargetNodeGeneration);
            Assert.Equal(7UL, record.AuthorityOwnerGeneration);
            Assert.Equal(8UL, record.OwnerLeaseGeneration);
            Assert.Null(record.SourceActor);
            Assert.Equal(vector.Header, ZLinkServiceWireCodec.EncodeApplicationRecord(
                parsed, vector.PayloadLength
            ));
        }

        using var legacy = JsonDocument.Parse(File.ReadAllText(
            Common.FrameworkTestEnvironment.GetWirePath("golden/stateful-message-v1.json")
        ));
        foreach (var section in new[] { "valid", "invalid" })
        foreach (var vector in legacy.RootElement.GetProperty(section).EnumerateArray())
        {
            if (vector.GetProperty("commandId").GetInt32() != commandId)
                continue;
            var head = Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!);
            Assert.False(ZLinkServiceWireCodec.TryDecodeServiceRecord(head, 2, out _, out _));
        }
    }

    [Fact]
    public void Runtime_validates_stateful_header_boundaries()
    {
        foreach (var vector in ReadCanonical())
        {
            var wire = Pb.ServiceRecord.Parser.ParseFrom(vector.Header);
            Compare(vector.Header, true);
            foreach (var (set, token) in FenceFields(wire))
            foreach (var value in new[] { 0UL, 1UL, (ulong)long.MaxValue, (ulong)long.MaxValue + 1, ulong.MaxValue })
            {
                var changed = wire.Clone();
                set(changed, value);
                Compare(changed.ToByteArray(), value != 0 && (token || value <= long.MaxValue));
            }
            foreach (var (high, low) in new[] { (0UL, 0UL), (0UL, ulong.MaxValue), (ulong.MaxValue, 0UL) })
            {
                var changed = wire.Clone();
                var operation = Operation(changed);
                operation.High = high;
                operation.Low = low;
                Compare(changed.ToByteArray(), high != 0 || low != 0);
            }
            foreach (var hop in new uint[] { 0, 8, 9, 255 })
            {
                var changed = wire.Clone();
                SetHop(changed, hop);
                Compare(changed.ToByteArray(), hop <= 8);
            }
            for (var length = 0; length < vector.Header.Length; length++)
                Compare(vector.Header[..length], false);
            Compare([.. vector.Header, 0], false);

            var missingHop = wire.Clone();
            SetHop(missingHop, null);
            Compare(missingHop.ToByteArray(), false);
            foreach (var invalid in new[] { "", "\0", new string('a', 256) })
            {
                var changed = wire.Clone();
                SetSource(changed, invalid);
                Compare(changed.ToByteArray(), false);
            }

            void Compare(byte[] head, bool expected)
            {
                Assert.Equal(expected, ZLinkServiceWireCodec.TryDecodeServiceRecord(
                    head, 2, out var decoded, out _, vector.PayloadLength
                ));
                if (expected)
                    Assert.Equal(head, ZLinkServiceWireCodec.EncodeApplicationRecord(
                        decoded, vector.PayloadLength
                    ));
            }
        }
    }

    [Theory]
    [InlineData(21)]
    [InlineData(22)]
    [InlineData(24)]
    [InlineData(25)]
    public void Runtime_encoder_rejects_values_outside_schema_bounds(int commandId)
    {
        var vector = ReadCanonical().First(vector =>
            (int)Pb.ServiceRecord.Parser.ParseFrom(vector.Header).CommandCase == commandId);
        foreach (var invalid in new[] { 0UL, (ulong)long.MaxValue + 1, ulong.MaxValue })
        {
            var wire = Pb.ServiceRecord.Parser.ParseFrom(vector.Header);
            foreach (var (set, token) in FenceFields(wire))
            {
                var changed = wire.Clone();
                set(changed, invalid);
                if (token && invalid != 0)
                    Assert.NotEmpty(ZLinkServiceWireCodec.EncodeApplicationRecord(changed, vector.PayloadLength));
                else
                    Assert.Throws<ArgumentException>(() =>
                        ZLinkServiceWireCodec.EncodeApplicationRecord(changed, vector.PayloadLength)
                    );
            }
        }
        foreach (var badHop in new uint?[] { null, 9 })
        {
            var wire = Pb.ServiceRecord.Parser.ParseFrom(vector.Header);
            SetHop(wire, badHop);
            Assert.Throws<ArgumentException>(() =>
                ZLinkServiceWireCodec.EncodeApplicationRecord(wire, vector.PayloadLength)
            );
        }
        var zeroOperation = Pb.ServiceRecord.Parser.ParseFrom(vector.Header);
        Operation(zeroOperation).High = 0;
        Operation(zeroOperation).Low = 0;
        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeApplicationRecord(zeroOperation, vector.PayloadLength)
        );
    }

    [Fact]
    public void Runtime_validates_the_utf8_source_spot_field()
    {
        (string Value, bool Accepted)[] cases =
        [
            ("valid", true),
            ("한글", true),
            (new string('a', 255), true),
            ("\ud800", false),
            ("\udc00", false),
            ("a\0b", false),
            ("", false),
            (new string('a', 256), false),
        ];
        foreach (var (value, accepted) in cases)
        {
            foreach (var vector in ReadCanonical())
            {
                var wire = Pb.ServiceRecord.Parser.ParseFrom(vector.Header);
                SetSource(wire, value);
                if (accepted)
                {
                    var encoded = ZLinkServiceWireCodec.EncodeApplicationRecord(wire, vector.PayloadLength);
                    Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(
                        encoded, 2, out var parsed, out _, vector.PayloadLength
                    ));
                    var projected = ZLinkServiceWireCodec.ProjectStateful(parsed, "mesh");
                Assert.Equal(value, projected.SourceActor?.ActorId ?? projected.SourceSpotId);
                }
                else
                {
                    Assert.Throws<ArgumentException>(() =>
                        ZLinkServiceWireCodec.EncodeApplicationRecord(wire, vector.PayloadLength)
                    );
                }
            }
        }
    }

    [Theory]
    [InlineData("spotSend-plain")]
    [InlineData("spotRequest-plain")]
    public void Runtime_rejects_invalid_utf8_in_the_source_spot(string name)
    {
        var vector = ReadCanonical().Single(item => item.Name == name);
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(
            vector.Header, 2, out _, out _, vector.PayloadLength
        ));
        var offset = vector.Header.AsSpan().IndexOf("source"u8);
        Assert.True(offset >= 0);
        vector.Header[offset] = 0xff;
        Assert.False(ZLinkServiceWireCodec.TryDecodeServiceRecord(
            vector.Header, 2, out _, out _, vector.PayloadLength
        ));
    }

    internal static IEnumerable<(byte[] Header, int PayloadLength, string Name)> ReadCanonical(int? commandId = null)
    {
        using var fixture = JsonDocument.Parse(File.ReadAllText(
            Common.FrameworkTestEnvironment.GetWirePath("golden/stateful-message-v2.json")
        ));
        foreach (var vector in fixture.RootElement.GetProperty("canonical").EnumerateArray())
        {
            var frames = vector.GetProperty("framesHex");
            var header = Convert.FromHexString(frames[0].GetString()!);
            var command = (int)Pb.ServiceRecord.Parser.ParseFrom(header).CommandCase;
            if ((command is (int)WireCommand.SpotSend or (int)WireCommand.SpotRequest
                or (int)WireCommand.ActorSend or (int)WireCommand.ActorRequest)
                && (commandId is null || command == commandId.Value))
                yield return (header, frames[1].GetString()!.Length / 2, vector.GetProperty("name").GetString()!);
        }
    }

    internal static (long Encode, long Decode, long EncodeOutput, long DecodeOutput)
        MeasureCanonicalHeader(byte[] header, int payloadLength, int calls, int warmup)
    {
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(
            header, 2, out var wire, out _, payloadLength));
        Assert.Equal(header, ZLinkServiceWireCodec.EncodeApplicationRecord(wire, payloadLength));
        var value = ZLinkServiceWireCodec.ProjectStateful(wire, "mesh");
        var source = value.SourceActor?.ActorId ?? value.SourceSpotId;
        var target = value.TargetActor.ActorId ?? value.TargetSpotId;
        var bindingRidLength = value.BoundSession?.SourceSessionRid.Length ?? 0;
        var decodeOutput = Allocated(() => new byte[value.TargetNodeRid.Size])
            + Allocated(() => new string('x', source.Length))
            + Allocated(() => new string('x', target.Length));
        if (bindingRidLength != 0)
            decodeOutput += Allocated(() => new byte[bindingRidLength]);

        return (
            Allocated(() => ZLinkServiceWireCodec.EncodeApplicationRecord(wire, payloadLength)),
            Allocated(Decode),
            Allocated(() => new byte[header.Length]),
            decodeOutput
        );

        ZLinkServiceWireCodec.StatefulRecord Decode()
        {
            if (!ZLinkServiceWireCodec.TryDecodeServiceRecord(header, 2, out var received, out _, payloadLength))
                throw new InvalidOperationException("The golden stateful record was rejected.");
            return ZLinkServiceWireCodec.ProjectStateful(received, "mesh");
        }

        long Allocated<T>(Func<T> run)
        {
            T retained = default!;
            var bytes = PerCallAllocation.MinWindow(
                () => retained = run(), calls, warmup: warmup, windows: 5
            );
            GC.KeepAlive(retained);
            return bytes;
        }
    }

    private static IEnumerable<(Action<Pb.ServiceRecord, ulong> Set, bool Token)> FenceFields(
        Pb.ServiceRecord wire
    )
    {
        if (wire.SpotSend is not null || wire.SpotRequest is not null)
        {
            yield return (static (record, value) => SpotFence(record).SpotObjectGeneration = value, false);
            yield return (static (record, value) => SpotFence(record).TargetNodeGeneration = value, true);
            yield return (static (record, value) => SpotFence(record).ExpectedAuthorityOwnerGeneration = value, false);
            yield return (static (record, value) => SpotFence(record).ExpectedOwnerLeaseGeneration = value, false);
            if (wire.SpotRequest is not null)
                yield return (static (record, value) => record.SpotRequest.Correlation = value, false);
            yield break;
        }
        yield return (static (record, value) => ActorFence(record).ActorObjectGeneration = value, false);
        yield return (static (record, value) => ActorFence(record).TargetNodeGeneration = value, true);
        yield return (static (record, value) => ActorFence(record).ExpectedAuthorityOwnerGeneration = value, false);
        yield return (static (record, value) => ActorFence(record).ExpectedOwnerLeaseGeneration = value, false);
        if (wire.ActorRequest is not null)
            yield return (static (record, value) => record.ActorRequest.Correlation = value, false);
        yield return (static (record, value) => SetSource(record, "source", value), false);
    }

    private static Pb.SpotRouteFence SpotFence(Pb.ServiceRecord wire) =>
        wire.SpotSend?.TargetSpot ?? wire.SpotRequest.TargetSpot;

    private static Pb.ActorRouteFence ActorFence(Pb.ServiceRecord wire) =>
        wire.ActorSend?.TargetActor ?? wire.ActorRequest.TargetActor;

    private static Pb.OperationId Operation(Pb.ServiceRecord wire) =>
        wire.SpotSend?.Operation ?? wire.SpotRequest?.Operation
        ?? wire.ActorSend?.Operation ?? wire.ActorRequest.Operation;

    private static void SetSource(Pb.ServiceRecord wire, string source, ulong generation = 4)
    {
        if (wire.SpotSend is { } spotSend)
            spotSend.SourceSpotId = source;
        else if (wire.SpotRequest is { } spotRequest)
            spotRequest.SourceSpotId = source;
        else if (wire.ActorSend is { } actorSend)
            actorSend.SourceActor = new() { ActorId = source, Generation = generation };
        else
            wire.ActorRequest.SourceActor = new() { ActorId = source, Generation = generation };
    }

    private static void SetHop(Pb.ServiceRecord wire, uint? hop)
    {
        if (wire.SpotSend is { } spotSend)
        {
            if (hop is { } value) spotSend.MessageFollowHopCount = value;
            else spotSend.ClearMessageFollowHopCount();
        }
        else if (wire.SpotRequest is { } spotRequest)
        {
            if (hop is { } value) spotRequest.MessageFollowHopCount = value;
            else spotRequest.ClearMessageFollowHopCount();
        }
        else if (wire.ActorSend is { } actorSend)
        {
            if (hop is { } value) actorSend.MessageFollowHopCount = value;
            else actorSend.ClearMessageFollowHopCount();
        }
        else if (hop is { } value)
            wire.ActorRequest.MessageFollowHopCount = value;
        else
            wire.ActorRequest.ClearMessageFollowHopCount();
    }
}
