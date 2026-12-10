// SPDX-License-Identifier: LicenseRef-Zlink
using System.Reflection;
using System.Text;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Contracts.Calls;

namespace Zlink.NetworkSync.Tests;

public class TestConnector : DispatchProxy
{
    private readonly Dictionary<string, Func<ZlinkStreamMessage<ZlinkStreamEncodedPayload>, CancellationToken, ValueTask>>
        _handlers = new();
    private readonly List<Func<ZlinkStreamConnectionStateChanged, CancellationToken, ValueTask>>
        _connectionStateHandlers = new();

    public List<(string Name, ZlinkStreamEncodedPayload Payload)> Sent { get; } = new();
    public int Subscriptions => _handlers.Count;
    /// <summary>When set, the next input send throws this exception instead of being recorded.</summary>
    public Exception? FailNextInputSend { get; set; }
    public TaskCompletionSource<bool>? BlockNextSendStarted { get; set; }
    public TaskCompletionSource<bool>? ReleaseBlockedSend { get; set; }
    /// <summary>Connection state reported to the client; a real connector throws on send unless Connected.</summary>
    public ZlinkStreamConnectionState State { get; set; } = ZlinkStreamConnectionState.Connected;
    private ZlinkStreamConnectorOptions Options { get; set; } = null!;

    public static (IZlinkStreamConnector Connector, TestConnector Transport) Create(IZlinkStreamPayloadCodec? codec = null)
    {
        var connector = Create<IZlinkStreamConnector, TestConnector>();
        var transport = (TestConnector)(object)connector;
        transport.Options = new() { Endpoint = new Uri("tcp://localhost:1"), PayloadCodec = codec };
        return (connector, transport);
    }

    public ValueTask Receive(string name, string json) =>
        Receive(new ZlinkStreamMessage<ZlinkStreamEncodedPayload>(
            name, default!, new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Json, Encoding.UTF8.GetBytes(json))));

    public ValueTask Receive(ZlinkStreamMessage<ZlinkStreamEncodedPayload> message) =>
        _handlers.TryGetValue(message.Name, out var handler) ? handler(message, default) : default;

    public async ValueTask ChangeConnectionState(
        ZlinkStreamConnectionState previous,
        ZlinkStreamConnectionState current
    )
    {
        var change = new ZlinkStreamConnectionStateChanged(previous, current, null);
        foreach (var handler in _connectionStateHandlers.ToArray())
            await handler(change, default);
    }

    protected override object? Invoke(MethodInfo? method, object?[]? args)
    {
        switch (method!.Name)
        {
            case "get_Options":
                return Options;
            case "get_State":
                return State;
            case "Send":
                return new SendCall(this, (ZlinkStreamEncodedPayload)args![0]!);
            case "On":
                var name = (string)args![0]!;
                var handler = (Func<ZlinkStreamMessage<ZlinkStreamEncodedPayload>, CancellationToken, ValueTask>)args[1]!;
                _handlers.Add(name, handler);
                return new Registration(() => _handlers.Remove(name));
            case "OnConnectionStateChanged":
                var connectionHandler =
                    (Func<ZlinkStreamConnectionStateChanged, CancellationToken, ValueTask>)args![0]!;
                _connectionStateHandlers.Add(connectionHandler);
                return new Registration(() => _connectionStateHandlers.Remove(connectionHandler));
            default:
                throw new NotSupportedException(method.Name);
        }
    }

    private sealed class Registration(Action unregister) : IDisposable
    {
        public void Dispose() => unregister();
    }

    private sealed class SendCall(TestConnector transport, ZlinkStreamEncodedPayload payload) : IZlinkStreamSendCall
    {
        private string? _name;
        public IZlinkStreamSendCall PacketName(string name)
        {
            _name = name;
            return this;
        }

        public async ValueTask Async(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (transport.BlockNextSendStarted is { } started && transport.ReleaseBlockedSend is { } release)
            {
                transport.BlockNextSendStarted = null;
                started.TrySetResult(true);
                await release.Task.WaitAsync(cancellationToken);
            }
            if (_name == "NetworkSyncInputV1" && transport.FailNextInputSend is { } failure)
            {
                transport.FailNextInputSend = null;
                throw failure;
            }
            transport.Sent.Add((_name ?? transport.Options.NameResolver.Resolve(payload.MessageType!), payload));
            return;
        }

        public IZlinkStreamSendCall Metadata(string key, string value) => throw new NotSupportedException();
        public IZlinkStreamSendCall Metadata(ZlinkStreamMetadata metadata) => throw new NotSupportedException();
        public IZlinkStreamSendCall Unreliable(byte channel) => this;
        public IZlinkStreamSendCall Compress() => throw new NotSupportedException();
    }
}
