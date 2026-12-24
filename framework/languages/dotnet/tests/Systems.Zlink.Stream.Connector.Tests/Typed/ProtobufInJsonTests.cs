using System.Text.Json;
using Google.Protobuf.WellKnownTypes;
using Systems.Zlink.Stream.Connector.Contracts;
using Xunit;

public sealed partial class StreamConnectorTests
{
    [Fact]
    public async Task TypedSendAndRequestRefuseAProtobufMessageInJsonWithoutWriting()
    {
        var connection = new UnreliableTestConnection();
        await using var connector = CreateUnreliableConnector(connection);
        await connector.Connect.Async();
        var message = new ListValue { Values = { Value.ForString("kept") } };

        foreach (
            var call in new Action[]
            {
                () => connector.Send(new ProtobufCarrier(message)),
                () => connector.Send(message),
                () => connector.Send(new Dictionary<string, ListValue> { ["key"] = message }),
                () => connector.Request(new ProtobufCarrier(message)),
                () => connector.Request(new List<ListValue> { message }),
            }
        )
        {
            var error = Assert.Throws<ZlinkStreamException>(call);
            Assert.Equal(ZlinkStreamErrorCode.ValidationFailed, error.Error.Code);
            Assert.IsType<JsonException>(error.Error.Exception);
            Assert.Contains($"Protobuf message '{typeof(ListValue).FullName}'", error.Message);
            Assert.Contains("message itself", error.Message);
            Assert.Contains("Protobuf codec", error.Message);
        }
        Assert.False(connection.HasWrite);
    }

    public sealed record ProtobufCarrier(ListValue Body);
}
