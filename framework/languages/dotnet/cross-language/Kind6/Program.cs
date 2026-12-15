using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;

const string PacketName = "Kind6Probe";
const string ControlName = "Kind6Control";

if (args[0] == "server")
{
    var builder = Host.CreateApplicationBuilder();
    builder.Logging.ClearProviders();
    var probe = new Probe();
    builder.Services.AddSingleton(probe);
    builder.Services.AddZLinkFramework(framework =>
    {
        var stream = framework.AddStreamNode("kind6.probe");
        stream.Bind(args[1]);
        stream.AddSession<Session>();
    });

    using var host = builder.Build();
    await host.StartAsync();
    Output.Line("READY");
    while (Console.ReadLine() is { } line)
    {
        var command = line.Split('\t');
        var context = await probe.Context.Task;
        if (command[0] == "CLOSE")
        {
            Output.Line("CLOSED");
            break;
        }

        var value = command[2] + new string('x', int.Parse(command[3]));
        var send = context.Client.Send(new Kind6Probe(value));
        if (command[1] != "-")
            send.Unreliable(byte.Parse(command[1]));
        await send.Async();
        Output.Line("ACCEPT", command[2]);
    }
    await host.StopAsync();
}
else
{
    await using var connector = ZlinkStreamConnectorFactory.Create(
        new ZlinkStreamConnectorOptions
        {
            Endpoint = new Uri(args[1]),
            DispatchMode = ZlinkStreamDispatchMode.Immediate,
            Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
#if XLANG_DOTNET_RECEIVE_LIMIT
            MaxReceivePayloadSize = 32 * 1024 * 1024,
#endif
        }
    );
    using var onPush = connector.On<Kind6Probe>(
        PacketName,
        (payload, _) =>
        {
            Output.Line("PUSH", payload.Payload.Value);
            return ValueTask.CompletedTask;
        }
    );
    using var onError = connector.OnErrorReceived(
        (error, _) =>
        {
            Output.Line("ERROR", error.ToString());
            return ValueTask.CompletedTask;
        }
    );
    using var onDisconnect = connector.OnDisconnected(
        (eventArgs, _) =>
        {
            Output.Line("CLOSED", eventArgs.CloseReason.ToString());
            return ValueTask.CompletedTask;
        }
    );
    await connector.Connect.Async();
    Output.Line("READY");
    while (Console.ReadLine() is { } line)
    {
        var command = line.Split('\t');
        if (command[0] == "CLOSE")
        {
            await connector.Close.Async();
            break;
        }
        var reply = await connector
            .Request(new Kind6Probe(command[1]))
            .PacketName(ControlName)
            .Async<Kind6Probe>();
        Output.Line("ECHO", reply.Value);
    }
}

internal sealed class Probe
{
    public TaskCompletionSource<IZLinkSessionContext> Context { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}

internal sealed class Session(Probe probe, IZLinkSessionContext context) : IZLinkSession
{
    public IZLinkSessionContext Context { get; } = context;

    public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
        ValueTask.CompletedTask;

    public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken cancellationToken)
    {
        Output.Line("ERROR", error.ToString());
        return ValueTask.CompletedTask;
    }

    public async ValueTask OnDispatchAsync(
        ZLinkSessionDispatchContext dispatch,
        ZLinkMessage payload,
        CancellationToken cancellationToken
    )
    {
        if (!probe.Context.TrySetResult(Context) && await probe.Context.Task != Context)
            throw new InvalidOperationException("Unexpected second session");
        await Context.Client.Reply(payload.Decode<Kind6Probe>()).Async();
    }
}

internal static class Output
{
    public static void Line(params string?[] fields) =>
        Console.WriteLine(string.Join('\t', fields));
}

public sealed record Kind6Probe([property: JsonPropertyName("value")] string Value);
