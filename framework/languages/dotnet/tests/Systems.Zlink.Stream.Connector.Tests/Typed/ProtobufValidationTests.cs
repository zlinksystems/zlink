using Google.Protobuf.WellKnownTypes;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;
using Zlink.Framework.Codecs.Protobuf;

public sealed partial class StreamConnectorTests
{
    [Fact]
    public async Task ProtobufCodecRejectsNonMessageValuesAndConnectorMapsFailureBeforeWrite()
    {
        var codec = ZLinkProtobufCodec.Default;
        Assert.Throws<InvalidOperationException>(() => codec.Encode("not a message"));
        Assert.Throws<InvalidOperationException>(() => codec.Encode<string?>(null));
        Assert.Throws<InvalidOperationException>(() =>
            codec.Decode<string>(
                new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Protobuf, ReadOnlyMemory<byte>.Empty)
            )
        );

        var connection = new UnreliableTestConnection();
        await using var connector = CreateUnreliableConnector(connection, payloadCodec: codec);
        await connector.Connect.Async();

        foreach (var invalid in new string?[] { "not a message", null })
        {
            var failure = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
                await connector.Send(invalid).Async()
            );
            Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, failure.Error.Code);
            Assert.False(connection.HasWrite);
        }

        await connector.Send(new StringValue { Value = "accepted" }).Async();
        var write = await connection.NextWriteAsync();
        Assert.Equal(ZlinkStreamCodec.Protobuf, write.Header.Codec);
        Assert.False(connection.HasWrite);
    }

    [Fact]
    public async Task TypedSendRejectsNullProtobufMessageBeforeWrite()
    {
        var connection = new UnreliableTestConnection();
        await using var connector = CreateUnreliableConnector(
            connection,
            payloadCodec: ZLinkProtobufCodec.Default
        );
        await connector.Connect.Async();

        var failure = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector.Send<StringValue?>(null).Async()
        );
        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, failure.Error.Code);
        Assert.False(connection.HasWrite);
    }

    [Fact]
    public async Task TypedRequestRejectsNonProtobufValueBeforeWrite()
    {
        var connection = new UnreliableTestConnection();
        await using var connector = CreateUnreliableConnector(
            connection,
            payloadCodec: ZLinkProtobufCodec.Default
        );
        await connector.Connect.Async();

        var failure = await Assert.ThrowsAsync<ZlinkStreamException>(async () =>
            await connector.Request("not a message").Async<StringValue>()
        );
        Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, failure.Error.Code);
        Assert.False(connection.HasWrite);
    }
}
