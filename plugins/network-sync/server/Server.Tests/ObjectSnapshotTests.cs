using System.Diagnostics.Metrics;
using System.Reflection;
using Microsoft.Extensions.Logging.Abstractions;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Contracts.Streams;
using Xunit;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class ObjectSnapshotTests
{
    [Fact]
    public async Task MissingIdProducesReliableRemoval()
    {
        var game = await Game.Start();
        game.Tick();
        game.Values.Remove(1);
        game.Tick();
        Assert.Contains(game.Transport.Packets, packet =>
            packet.Channel is null && packet.Message is NetworkSyncObjectsV2 objects
                && objects.Packet.Removed.SequenceEqual(new uint[] { 1 }));
    }

    [Theory]
    [InlineData("duplicate", typeof(ArgumentException))]
    [InlineData("oversized", typeof(ArgumentException))]
    [InlineData("over-60-kib", typeof(ArgumentException))]
    [InlineData("capacity", typeof(InvalidOperationException))]
    public async Task InvalidPutPropagatesAndClosesSpot(string invalid, Type exception)
    {
        var game = await Game.Start();
        game.Invalid = invalid;
        Assert.IsType(exception, Record.Exception(game.Tick));
        Assert.Contains("CloseAsync", FakeProxy.CallsOf(game.Context));
    }

    [Fact]
    public async Task FragmentsUseObjectBoundariesAndFeedbackOnlyOnFirst()
    {
        var game = await Game.Start();
        game.Values[2] = "two";
        game.Values[3] = "three";
        game.Tick();
        game.Transport.Packets.Clear();
        game.Values[1] = new string('a', 500);
        game.Values[2] = new string('b', 500);
        game.Values[3] = new string('c', 500);
        game.Input(target: 2);
        game.Tick();

        var fragments = game.Transport.Packets.Where(packet => packet.Channel.HasValue).ToArray();
        Assert.Equal(new byte?[] { 1, 2, 3 }, fragments.Select(packet => packet.Channel));
        for (var i = 0; i < fragments.Length; i++)
        {
            var message = Assert.IsType<NetworkSyncObjectsV2>(fragments[i].Message);
            Assert.Equal(i, message.Packet.Index);
            var record = Assert.Single(message.Packet.Records);
            Assert.Equal((uint)(i + 1), record.Id);
            Assert.Equal(502, record.Value.Length);
            Assert.Equal(i == 0, message.Packet.Feedback is not null);
            if (i == 0)
            {
                Assert.Equal(2UL, message.Packet.Feedback!.LastAppliedInputTick);
                Assert.Equal(9UL, message.Packet.Feedback.Input?.T1Us);
            }
        }
    }

    [Fact]
    public async Task OversizedDatagramUsesReliableSendAndCountsOneObject()
    {
        long count = 0;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Name == "zlink.network_sync.objects.too_large")
                meterListener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => count += value);
        listener.Start();

        var game = await Game.Start();
        game.Tick();
        game.Transport.Packets.Clear();
        game.Values[2] = new string('b', 891);
        game.Tick();
        Assert.Contains(game.Transport.Packets, packet =>
            packet.Channel is null && packet.Message is NetworkSyncObjectsV2 objects
                && objects.Packet.Records.Any(record => record.Id == 2));
        Assert.Equal(1, count);
    }

    [Fact]
    public async Task NewlyVisibleObjectsPrecedeAccumulatedScoreAndExitClearsIt()
    {
        var game = await Game.Start(1);
        game.Values[1] = new string('a', 500);
        game.Values[2] = new string('b', 500);
        game.Visible[1] = 1;
        game.Visible[2] = 100;
        game.Tick();
        game.Tick();
        game.Values[3] = new string('c', 500);
        game.Visible[3] = 1;
        game.Transport.Packets.Clear();
        game.Tick();
        Assert.Equal(3u, game.OnlyPeriodicId());
        game.Visible.Remove(2);
        game.Transport.Packets.Clear();
        game.Tick();
        Assert.Contains(game.Transport.Packets, packet => packet.Channel is null
            && packet.Message is NetworkSyncObjectsV2 objects && objects.Packet.Removed.Contains(2u));
        game.Visible[2] = 1;
        game.Transport.Packets.Clear();
        game.Tick();
        Assert.Equal(2u, game.OnlyPeriodicId());
        game.Transport.Packets.Clear();
        game.Tick();
        Assert.Equal(3u, game.OnlyPeriodicId());
    }

    [Fact]
    public async Task ReuseWaitsForAllDeletionSends()
    {
        var game = await Game.Start();
        var second = await game.Join("second");
        game.Tick();
        var release = new TaskCompletionSource();
        second.HoldDeletion = release.Task;
        game.Values.Remove(1);
        game.Tick();
        game.Values[1] = "new";
        Assert.Throws<ArgumentException>(game.Tick);
        release.SetException(new Systems.Zlink.ZlinkSubmitException(
            Systems.Zlink.ZlinkSubmitException.ErrorCode.NotConnected));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReuseAfterSendFailureOrLeave(bool leave)
    {
        var game = await Game.Start();
        var second = await game.Join("second");
        game.Tick();
        var release = new TaskCompletionSource();
        second.HoldDeletion = release.Task;
        game.Values.Remove(1);
        game.Tick();
        if (leave)
            await game.Leave("second");
        else
            release.SetException(new Systems.Zlink.ZlinkSubmitException(
                Systems.Zlink.ZlinkSubmitException.ErrorCode.NotConnected));
        game.Values[1] = "new";
        game.Tick();
        if (leave)
            release.SetResult();
        Assert.Contains(game.Transport.Packets, packet => packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Tick == 3 && objects.Packet.Records.Any(record => record.Id == 1u));
    }

    [Fact]
    public async Task MissingWireCodecFailsOnFirstSendAndClosesSpot()
    {
        var game = await Game.Start();
        game.Transport.UseJsonFallback = true;
        var error = Assert.Throws<InvalidOperationException>(game.Tick);
        Assert.Equal("NetworkSyncWireCodec is not registered", error.Message);
        Assert.Contains("CloseAsync", FakeProxy.CallsOf(game.Context));
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(1, true)]
    [InlineData(255, true)]
    [InlineData(256, false)]
    public async Task ValidatesFragmentBudget(int fragments, bool valid)
    {
        var error = await Record.ExceptionAsync(() => Game.Start(fragments));
        if (valid)
            Assert.Null(error);
        else
            Assert.IsType<ArgumentOutOfRangeException>(error);
    }

    internal sealed class Transport : IZLinkBoundSession
    {
        public bool UseJsonFallback { get; set; }
        public Task? HoldDeletion { get; set; }
        public List<(byte? Channel, object? Message)> Packets { get; } = [];
        public IZLinkBoundSessionSendCall Send<TMessage>(TMessage message) => new Call(this, message);
        public ValueTask DisconnectAsync(CancellationToken cancellationToken = default) => ValueTask.CompletedTask;

        private sealed class Call(Transport transport, object? message) : IZLinkBoundSessionSendCall
        {
            private byte? _channel;
            public IZLinkBoundSessionSendCall Unreliable(byte channel) { _channel = channel; return this; }
            public IZLinkBoundSessionSendCall Metadata(string key, string value) => this;
            public IZLinkBoundSessionSendCall Metadata(ZLinkMessageMetadata metadata) => this;

            public ValueTask Async()
            {
                if (transport.UseJsonFallback && message is NetworkSyncObjectsV2 fallback)
                    _ = System.Text.Json.JsonSerializer.Serialize(fallback);
                if (_channel.HasValue && message is NetworkSyncObjectsV2 objects
                    && objects.Packet.Records.Sum(record => record.Value.Length + 6) + 120 > 890)
                    return ValueTask.FromException((Exception)Activator.CreateInstance(typeof(Systems.Zlink.ZlinkSubmitException),
                        BindingFlags.NonPublic | BindingFlags.Instance, null,
                        [Systems.Zlink.ZlinkSubmitException.ErrorCode.InvalidArgument, 90], null)!);

                transport.Packets.Add((_channel, message));
                return message is NetworkSyncObjectsV2 packet && packet.Packet.Removed.Count != 0
                    && transport.HoldDeletion is { } hold ? new ValueTask(hold) : ValueTask.CompletedTask;
            }
        }
    }

    private sealed class Game(IZLinkSpotContext context, ManualTime clock, Dictionary<string, Transport> transports, int fragments)
        : NetworkSyncSpot<Game, IZLinkActor, int, int, string>(context, NullLogger.Instance, actor => transports[actor.Context.ActorId], clock),
            INetworkSyncInterest<string>
    {
        private static readonly MethodInfo OnTimer = typeof(NetworkSyncSpot<Game, IZLinkActor, int, int, string>)
            .GetMethod("OnTimer", BindingFlags.Instance | BindingFlags.NonPublic)!;
        public Transport Transport => transports["actor"];
        public Dictionary<uint, string> Values { get; } = new() { [1] = "one" };
        public Dictionary<uint, float> Visible { get; } = [];
        public string? Invalid { get; set; }
        protected override NetworkSyncOptions Options => new() { TickRate = 20, SnapshotRate = 20, SnapshotFragments = fragments };

        public static async Task<Game> Start(int fragments = 4)
        {
            var game = new Game(FakeProxy.Make<IZLinkSpotContext>(("get_SpotId", "match")),
                new ManualTime(), [], fragments);
            ((IZLinkSpot)game).Configure();
            await ((IZLinkSpot)game).OnInitializeAsync(default);
            await game.Join("actor");
            return game;
        }

        internal async Task<Transport> Join(string id)
        {
            var transport = new Transport();
            transports.Add(id, transport);
            await ((IZLinkSpotActorMembershipLifecycle<IZLinkActor>)this).OnJoinedActorAsync(Actor(id), default);
            return transport;
        }

        internal ValueTask Leave(string id) =>
            ((IZLinkSpotActorMembershipLifecycle<IZLinkActor>)this).OnLeaveActorAsync(Actor(id), default);

        private static IZLinkActor Actor(string id) => FakeProxy.Make<IZLinkActor>(
            ("get_Context", FakeProxy.Make<IZLinkActorContext>(("get_ActorId", id))));

        internal void Input(ulong target)
        {
            var receive = typeof(NetworkSyncSpot<Game, IZLinkActor, int, int, string>)
                .GetMethod("ReceiveInput", BindingFlags.Instance | BindingFlags.NonPublic)!;
            receive.Invoke(this, [Actor("actor"), new NetworkSyncInputV1<int, int>("match", 1, target, 9, 1, [])]);
        }

        public void Tick()
        {
            clock.Advance(TimeSpan.FromMilliseconds(50));
            OnTimer.Invoke(this, BindingFlags.DoNotWrapExceptions, null, null, null);
        }

        public uint OnlyPeriodicId() => Assert.Single(Assert.IsType<NetworkSyncObjectsV2>(
            Assert.Single(Transport.Packets.Where(packet => packet.Channel.HasValue)).Message).Packet.Records).Id;

        protected override ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId, ZLinkMessage request, CancellationToken ct) =>
            ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public override void Step(in NetworkSyncStep<int, int> step) { }
        public override void CaptureObjects(NetworkSyncObjectWriter<string> writer)
        {
            foreach (var (id, value) in Values)
                writer.Put(new(id), value);
            if (Invalid == "duplicate")
                writer.Put(new(1), "again");
            if (Invalid == "oversized")
                writer.Put(new(2), new string('x', 65537));
            if (Invalid == "over-60-kib")
                writer.Put(new(2), new string('x', 61439)); // JSON adds two quote bytes.
            if (Invalid == "capacity")
                for (uint id = 2; id <= 16385; id++)
                    writer.Put(new(id), "");
        }

        public void Select(string actorId, NetworkSyncObjectView<string> objects, NetworkSyncInterestWriter interest)
        {
            if (Visible.Count == 0)
                foreach (var id in Values.Keys)
                    interest.Show(new(id));
            else
                foreach (var (id, score) in Visible)
                    interest.Show(new(id), score);
        }
    }
}
