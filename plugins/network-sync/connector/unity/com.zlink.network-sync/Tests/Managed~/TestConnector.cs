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
    public List<(string Name, byte? Channel)> SendChannels { get; } = new();
    public List<(byte? Channel, ZlinkStreamEncodedPayload Payload)> RejectedInputs { get; } = new();
    public int Subscriptions => _handlers.Count;
    /// <summary>When set, the next input send throws this exception instead of being recorded.</summary>
    public Exception? FailNextInputSend { get; set; }
    public Exception? FailNextActionSend { get; set; }
    public TaskCompletionSource<bool>? BlockNextSendStarted { get; set; }
    public TaskCompletionSource<bool>? ReleaseBlockedSend { get; set; }
    /// <summary>Connection state reported to the client; a real connector throws on send unless Connected.</summary>
    public ZlinkStreamConnectionState State { get; set; } = ZlinkStreamConnectionState.Connected;
    private ZlinkStreamConnectorOptions Options { get; } = new() { Endpoint = new Uri("tcp://localhost:1") };

    public static (IZlinkStreamConnector Connector, TestConnector Transport) Create()
    {
        var connector = Create<IZlinkStreamConnector, TestConnector>();
        return (connector, (TestConnector)(object)connector);
    }

    public ValueTask Receive(string name, string json)
    {
        if (!_handlers.TryGetValue(name, out var handler))
            return default;
        return handler(new ZlinkStreamMessage<ZlinkStreamEncodedPayload>(
            name, default!, new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Json, Encoding.UTF8.GetBytes(json))), default);
    }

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
        private byte? _channel;

        public IZlinkStreamSendCall Unreliable(byte channel)
        {
            _channel = channel;
            return this;
        }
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
                transport.RejectedInputs.Add((_channel, payload));
                throw failure;
            }
            if (_name == "NetworkSyncActionsV1" && transport.FailNextActionSend is { } actionFailure)
            {
                transport.FailNextActionSend = null;
                throw actionFailure;
            }
            var name = _name ?? transport.Options.NameResolver.Resolve(payload.MessageType!);
            transport.Sent.Add((name, payload));
            transport.SendChannels.Add((name, _channel));
            return;
        }

        public IZlinkStreamSendCall Metadata(string key, string value) => throw new NotSupportedException();
        public IZlinkStreamSendCall Metadata(ZlinkStreamMetadata metadata) => throw new NotSupportedException();
        public IZlinkStreamSendCall Compress() => throw new NotSupportedException();
    }
}
