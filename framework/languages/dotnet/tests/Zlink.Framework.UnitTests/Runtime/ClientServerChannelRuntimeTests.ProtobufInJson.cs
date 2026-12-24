using System.Collections.Concurrent;
using System.Text.Json;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed partial class ClientServerChannelRuntimeTests
{
    [Fact]
    public async Task Channel_send_request_and_reply_refuse_a_protobuf_message_inside_json()
    {
        var received = new ConcurrentQueue<ProtobufCarrier>();
        var services = new ServiceCollection();
        services.AddSingleton(received);
        services.AddZLinkFramework(options =>
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .AddSendHandler<ProtobufCarrierHandler, ProtobufCarrier>()
                .AddRequestHandler<ProtobufCarrierHandler, ProtobufCarrier, ProtobufCarrier>()
        );
        await using var server = services.BuildServiceProvider();
        var serverRuntime = server.GetRequiredService<ZLinkFrameworkRuntime>();
        await serverRuntime.StartAsync(CancellationToken.None);
        var serverState = await serverRuntime.EnsureStartedStateAsync(CancellationToken.None);
        var endpoint = (
            await GetServerBundle(serverState, "work").ClientServerServer!.ReadAsync()
        ).AdvertisedEndpoint;
        await using var client = CreateClient(endpoint);
        var clientRuntime = client.GetRequiredService<ZLinkFrameworkRuntime>();
        await clientRuntime.StartAsync(CancellationToken.None);
        try
        {
            var route = client.GetRequiredService<IZLinkRouteClient>();
            var refused = new ProtobufCarrier("refused", ProtobufInJsonTests.Message());

            ProtobufInJsonTests.AssertRefusal(
                typeof(ListValue),
                await Assert.ThrowsAnyAsync<JsonException>(async () =>
                    await route.SendToChannel("work", refused).Async()
                )
            );
            ProtobufInJsonTests.AssertRefusal(
                typeof(ListValue),
                await Assert.ThrowsAnyAsync<JsonException>(async () =>
                    await route.RequestToChannel("work", refused).Async<ProtobufCarrier>()
                )
            );
            var reply = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new ProtobufCarrier("refused reply"))
                    .Async<ProtobufCarrier>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InternalFailure, reply.Kind);

            Assert.Equal(
                "valid",
                (
                    await route
                        .RequestToChannel("work", new ProtobufCarrier("valid"))
                        .Async<ProtobufCarrier>()
                ).Text
            );
            var decode = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await route
                    .RequestToChannel("work", new ProtobufCarrier("JSON reply"))
                    .Async<ListValue>()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, decode.Kind);
            ProtobufInJsonTests.AssertDecodeRefusal(decode.InnerException);
            Assert.Equal(
                ["refused reply", "valid", "JSON reply"],
                received.Select(message => message.Text)
            );
        }
        finally
        {
            await clientRuntime.StopAsync(CancellationToken.None);
            await serverRuntime.StopAsync(CancellationToken.None);
        }
    }

    public sealed record ProtobufCarrier(string Text, ListValue? Body = null);

    private sealed class ProtobufCarrierHandler(ConcurrentQueue<ProtobufCarrier> received)
        : IZLinkSendHandler<ProtobufCarrier>,
            IZLinkRequestHandler<ProtobufCarrier, ProtobufCarrier>
    {
        ValueTask IZLinkSendHandler<ProtobufCarrier>.HandleAsync(
            ProtobufCarrier message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            received.Enqueue(message);
            return ValueTask.CompletedTask;
        }

        ValueTask<ProtobufCarrier> IZLinkRequestHandler<
            ProtobufCarrier,
            ProtobufCarrier
        >.HandleAsync(
            ProtobufCarrier message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            received.Enqueue(message);
            return ValueTask.FromResult(
                message.Text == "refused reply"
                    ? new ProtobufCarrier("reply", ProtobufInJsonTests.Message())
                    : message
            );
        }
    }
}
