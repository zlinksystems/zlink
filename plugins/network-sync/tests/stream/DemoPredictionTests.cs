using Zlink.NetworkSync.Wire;
using System.Text.Json;
using Xunit;
using System.Reflection;
using Systems.Zlink.Stream.Connector;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Contracts.Calls;
using Zlink.NetworkSync.FpsDemo;

namespace Zlink.NetworkSync.Interop;

public sealed class DemoPredictionTests
{
    [Fact]
    public async Task VirtualMatchClientRunsInputBeforeSnapshotAndConvergesAfterServerCorrection()
    {
        var match = new VirtualMatch(20, NetworkProfile.All[0]);
        await match.StartAsync();
        var peer = await match.JoinAsync("virtual-player");
        var predictor = new IntegerPredictor();
        using var client = new NetworkSyncClient<int, int, int>(() => match.Now);
        client.Attach(peer.Connector(), MatchSettings.MatchId);
        client.WithPrediction(predictor);
        await client.Advance(TimeSpan.Zero, 0);

        var submitted = 0;
        var converged = false;
        ulong? lastSubmittedTick = null;
        for (ulong tick = 1; tick <= 24; tick++)
        {
            await match.TickAsync(match.TickDeadline(tick));
            await match.AdvanceAsync(match.TickDeadline(tick) + 50_000);
            await client.Advance(TimeSpan.FromMilliseconds(50), 1);
            if (peer.LastInput is { } input && input.TargetTick != lastSubmittedTick)
            {
                submitted++;
                lastSubmittedTick = input.TargetTick;
            }
            if (peer.Snapshots.Count != 0 && peer.Snapshots[^1].State == predictor.State)
                converged = true;
        }

        Assert.True(submitted > 0);
        Assert.NotEmpty(peer.Snapshots);
        Assert.True(converged);
        Assert.True(predictor.Restores > 0);
    }

    [Fact]
    public async Task DemoPredictionMovesOnAdvanceAndRestoresAnAuthoritativeSnapshot()
    {
        var predictor = new DemoPredictor("local");
        var transport = TestTransport.Create();
        ulong now = 0;
        using var client = new NetworkSyncClient<Point, Point, RoomSyncObject>(() => now);
        var rejected = new List<Exception>();
        client.SnapshotRejected += rejected.Add;
        client.Attach(transport.Connector, "demo-match");
        client.WithPrediction(predictor);
        transport.Predictor = predictor;
        transport.SetClock = value => now = value;
        await client.Advance(TimeSpan.Zero, default);

        now += 100_000;
        await client.Advance(TimeSpan.FromMilliseconds(100), new Point(1, 0, 0));

        Assert.Empty(rejected);
        Assert.Equal(DemoPredictor.UnitsPerTick, transport.PositionAtInput.X, 6);
        await client.Advance(TimeSpan.Zero, default);
        Assert.Equal(0, predictor.Position.X, 6);
        Assert.True(transport.SnapshotCount > 2);
    }

    private sealed class IntegerPredictor : INetworkSyncPredictor<int, int, int>
    {
        public int State;
        public int Restores;

        public byte[] Save() => BitConverter.GetBytes(State);
        public void Restore(NetworkSyncObjectId id, int server)
        {
            State = server;
            Restores++;
        }
        public void RunTick(in NetworkSyncPredictionTick<int, int> tick) => State += tick.Input;
        public bool Matches(NetworkSyncObjectId id, int server, byte[] predicted) =>
            server == BitConverter.ToInt32(predicted);
    }

    public class TestTransport : DispatchProxy
    {
        private readonly Dictionary<string, Func<ZlinkStreamMessage<ZlinkStreamEncodedPayload>, CancellationToken, ValueTask>> _handlers = new();
        private ZlinkStreamConnectorOptions _options = new() { Endpoint = new Uri("tcp://localhost:1") };

        public IZlinkStreamConnector Connector { get; private set; } = null!;
        internal DemoPredictor? Predictor { get; set; }
        internal Point PositionAtInput { get; private set; }
        public Action<ulong>? SetClock { get; set; }
        internal int SnapshotCount { get; private set; }

        public static TestTransport Create()
        {
            var connector = Create<IZlinkStreamConnector, TestTransport>();
            var transport = (TestTransport)(object)connector;
            transport.Connector = connector;
            return transport;
        }

        protected override object? Invoke(MethodInfo? method, object?[]? args) => method!.Name switch
        {
            "get_Options" => _options,
            "get_State" => ZlinkStreamConnectionState.Connected,
            "On" => Register((string)args![0]!,
                (Func<ZlinkStreamMessage<ZlinkStreamEncodedPayload>, CancellationToken, ValueTask>)args[1]!),
            "OnConnectionStateChanged" => new Registration(static () => { }),
            "Send" => new SendCall(this, (ZlinkStreamEncodedPayload)args![0]!),
            _ => throw new NotSupportedException(method.Name),
        };

        private IDisposable Register(string name, Func<ZlinkStreamMessage<ZlinkStreamEncodedPayload>, CancellationToken, ValueTask> handler)
        {
            _handlers.Add(name, handler);
            return new Registration(() => _handlers.Remove(name));
        }

        private ValueTask Deliver<T>(string name, T packet)
        {
            if (name == NetworkSyncPackets.Snapshot)
                SnapshotCount++;
            var payload = packet is ObjectPacket objects
                ? new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, ObjectWire.Encode(objects))
                : packet!.ToJson();
            return _handlers[name](new ZlinkStreamMessage<ZlinkStreamEncodedPayload>(name, default!, payload), default);
        }

        private async ValueTask SendAsync(string name, ZlinkStreamEncodedPayload payload)
        {
            if (name == NetworkSyncPackets.Ping)
            {
                var ping = payload.FromJson<NetworkSyncPingV1>();
                SetClock!(ping.T1Us + 1);
                await Deliver(NetworkSyncPackets.Pong, new NetworkSyncPongV1
                {
                    Anchor = Anchor(0),
                    ProbeId = ping.ProbeId,
                    T1Us = ping.T1Us,
                    HoldUs = 0,
                });
                await Deliver(NetworkSyncPackets.Snapshot, Snapshot(0));
                await Deliver(NetworkSyncPackets.Snapshot, Snapshot(1));
                return;
            }

            if (name == NetworkSyncPackets.Input)
            {
                var input = payload.FromJson<NetworkSyncInputV1<Point, Point>>();
                PositionAtInput = Predictor!.Position;
                await Deliver(NetworkSyncPackets.Snapshot, Snapshot(input.TargetTick));
            }
        }

        private static ObjectPacket Snapshot(ulong tick) => new()
        {
            MatchId = "demo-match", Epoch = 1, Tick = tick, TickUs = 50_000,
            Records = new[]
            {
                new SnapshotRecord(1, JsonSerializer.SerializeToUtf8Bytes(
                    new RoomSyncObject(player: new PlayerView("local", new Point(0, 0, 0), 100)),
                    ZlinkStreamJsonCodec.SerializerOptions)),
            },
        };

        private static MatchTimelineAnchor Anchor(ulong tick) => new()
        {
            MatchId = "demo-match",
            Epoch = 1,
            Tick = tick,
            TickUs = 50_000,
            SinceTickUs = 0,
        };

        private sealed class Registration(Action dispose) : IDisposable
        {
            public void Dispose() => dispose();
        }

        private sealed class SendCall(TestTransport transport, ZlinkStreamEncodedPayload payload) : IZlinkStreamSendCall
        {
            private string _name = null!;
            public IZlinkStreamSendCall PacketName(string name) { _name = name; return this; }
            public ValueTask Async(CancellationToken cancellationToken = default) => transport.SendAsync(_name, payload);
            public IZlinkStreamSendCall Metadata(string key, string value) => throw new NotSupportedException();
            public IZlinkStreamSendCall Metadata(ZlinkStreamMetadata metadata) => throw new NotSupportedException();
            public IZlinkStreamSendCall Unreliable(byte channel) => this;
            public IZlinkStreamSendCall Compress() => throw new NotSupportedException();
        }
    }
}
