using System.Diagnostics.Metrics;
using System.Reflection;
using Microsoft.Extensions.Logging.Abstractions;
using Systems.Zlink;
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

    [Fact]
    public async Task RejectedRemovalIsRetriedAtNextOpportunity()
    {
        var game = await Game.Start();
        game.Tick();
        game.Values.Remove(1);
        game.Transport.RejectNextReliable = true;
        game.Tick();
        Assert.DoesNotContain(game.Transport.Packets, packet => packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Removed.Contains(1u));

        game.Tick();

        Assert.Contains(game.Transport.Packets, packet => packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Tick == 3 && objects.Packet.Removed.Contains(1u));
    }

    [Fact]
    public async Task RejectedRemovalIsNotRetriedAfterObjectReappears()
    {
        var game = await Game.Start();
        game.Tick();
        game.Values.Remove(1);
        game.Transport.RejectNextReliable = true;
        game.Tick();
        game.Values[1] = "returned";
        game.Transport.Packets.Clear();

        game.Tick();

        Assert.DoesNotContain(game.Transport.Packets, packet => packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Removed.Contains(1u));
        Assert.Contains(game.Transport.Packets, packet => packet.Channel.HasValue
            && packet.Message is NetworkSyncObjectsV2 objects && objects.Packet.Records.Any(record => record.Id == 1u));
    }

    [Fact]
    public async Task RejectedExitIsRetriedOnlyForRecipientsThatStillCannotSeeTheObject()
    {
        var game = await Game.Start();
        var second = await game.Join("second");
        game.Values[2] = "two";
        game.Visible[1] = 1;
        game.Visible[2] = 1;
        game.Tick();

        game.Visible.Remove(1);
        game.Transport.RejectNextReliable = true;
        second.RejectNextReliable = true;
        game.Tick();
        Assert.False(game.Transport.RejectNextReliable);
        Assert.False(second.RejectNextReliable);
        game.Transport.Packets.Clear();
        second.Packets.Clear();

        game.SecondVisible = new() { [1] = 1, [2] = 1 };
        game.Values[1] = "returned";
        game.Tick();

        Assert.Contains(game.Transport.Packets, packet => packet.Channel is null
            && packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Tick == 3 && objects.Packet.Removed.SequenceEqual(new uint[] { 1 }));
        Assert.DoesNotContain(second.Packets, packet => packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Removed.Contains(1u));
        Assert.Contains(second.Packets, packet => packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Tick == 3 && objects.Packet.Records.Any(record => record.Id == 1
                && System.Text.Json.JsonSerializer.Deserialize<string>(record.Value) == "returned"));

        game.Transport.Packets.Clear();
        game.Tick();
        Assert.DoesNotContain(game.Transport.Packets, packet => packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Removed.Contains(1u));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UnsubmittedDeletionDoesNotBlockReuse(bool previousFaulted)
    {
        var game = await Game.Start();
        game.Tick();
        var transport = game.Transport;
        var preceding = new TaskCompletionSource();
        transport.HoldPeriodic = preceding.Task;
        game.Tick();
        game.Values.Remove(1);
        game.Tick();
        var deletion = game.PendingSnapshot();

        if (previousFaulted)
        {
            preceding.SetException(new InvalidOperationException("preceding send failed"));
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => deletion);
            Assert.Equal("preceding send failed", error.Message);
            // Observe both the queued removal and the preceding selection before the next opportunity.
            Assert.Throws<InvalidOperationException>(game.ObserveRecipient);
            Assert.Throws<InvalidOperationException>(game.ObserveRecipient);
        }
        else
        {
            await game.Disconnect();
            preceding.SetResult();
            await deletion;
            game.ReplaceTransport();
            game.Ping();
        }

        Assert.DoesNotContain(transport.Packets, packet => packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Removed.Contains(1u));
        transport.HoldPeriodic = null;
        game.Values[1] = "reused";
        game.Tick();
        Assert.Equal(0, game.PendingDeletionIds());
        Assert.Contains(game.Transport.Packets, packet => packet.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Tick == 4 && objects.Packet.Records.Any(record => record.Id == 1
                && System.Text.Json.JsonSerializer.Deserialize<string>(record.Value) == "reused"));
    }

    [Fact]
    public async Task OnlyReliableSnapshotPacketsCarryTheReliableFlag()
    {
        var game = await Game.Start();
        game.Tick();
        var initial = Assert.Single(game.Transport.Packets);
        Assert.Null(initial.Channel);
        Assert.True(Assert.IsType<NetworkSyncObjectsV2>(initial.Message).Packet.Reliable);

        game.Transport.Packets.Clear();
        game.Values.Remove(1);
        game.Values[2] = "two";
        game.Tick();

        var periodic = Assert.Single(game.Transport.Packets, packet => packet.Channel.HasValue);
        Assert.False(Assert.IsType<NetworkSyncObjectsV2>(periodic.Message).Packet.Reliable);
        var removal = Assert.Single(game.Transport.Packets, packet => packet.Channel is null);
        Assert.True(Assert.IsType<NetworkSyncObjectsV2>(removal.Message).Packet.Reliable);
    }

    [Theory]
    [InlineData("duplicate", typeof(ArgumentException))]
    [InlineData("oversized", typeof(ArgumentException))]
    [InlineData("over-60-kib", typeof(ArgumentException))]
    [InlineData("capacity", typeof(InvalidOperationException))]
    [InlineData("priority-nan", typeof(ArgumentOutOfRangeException))]
    [InlineData("priority-negative", typeof(ArgumentOutOfRangeException))]
    [InlineData("priority-zero", typeof(ArgumentOutOfRangeException))]
    [InlineData("priority-infinity", typeof(ArgumentOutOfRangeException))]
    [InlineData("priority-negative-infinity", typeof(ArgumentOutOfRangeException))]
    [InlineData("weight-nan", typeof(ArgumentOutOfRangeException))]
    [InlineData("weight-negative", typeof(ArgumentOutOfRangeException))]
    [InlineData("weight-zero", typeof(ArgumentOutOfRangeException))]
    [InlineData("weight-infinity", typeof(ArgumentOutOfRangeException))]
    [InlineData("weight-negative-infinity", typeof(ArgumentOutOfRangeException))]
    [InlineData("weight-and-id", typeof(ArgumentOutOfRangeException))]
    public async Task InvalidPutPropagatesAndClosesSpot(string invalid, Type exception)
    {
        var game = await Game.Start();
        game.Invalid = invalid;
        if (invalid.StartsWith("weight-", StringComparison.Ordinal) || invalid == "weight-and-id")
            game.Values[1] = "weighted";
        Assert.IsType(exception, Record.Exception(() => game.Tick()));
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
    public async Task EqualScoresAreOrderedByObjectId()
    {
        var game = await Game.Start(2);
        game.Values[2] = new string('b', 500);
        game.Visible[2] = 1;
        game.Visible[1] = 1;
        game.Tick();
        game.Transport.Packets.Clear();

        game.Tick();

        Assert.Equal(new uint[] { 1, 2 }, game.PeriodicPackets().SelectMany(packet => packet.Records).Select(record => record.Id));
    }

    [Fact]
    public async Task NewlyVisibleObjectsContinueIntoTheNextFragment()
    {
        var game = await Game.Start(2);
        game.Values[1] = new string('a', 500);
        game.Visible[1] = 1;
        game.Tick();
        game.Values[2] = new string('b', 500);
        game.Values[3] = new string('c', 500);
        game.Visible.Remove(1);
        game.Visible[2] = 1;
        game.Visible[3] = 1;
        game.Transport.Packets.Clear();

        game.Tick();

        Assert.Equal(new uint[] { 2, 3 }, game.PeriodicPackets()
            .SelectMany(packet => packet.Records).Select(record => record.Id));
    }

    [Theory]
    [InlineData(30_000, new int[] { 2, 1 })]
    [InlineData(32_000, new int[] { 1, 1, 1 })]
    [InlineData(60 * 1024 - 2, new int[] { 1, 1, 1 })]
    public async Task InitialGroupingUsesReliableLimitAndFirstPeriodicAttemptUsesNoLimit(int valueLength, int[] reliableGroups)
    {
        var game = await Game.Start();
        game.Transport.UnreliableLimit = int.MaxValue;
        for (uint id = 1; id <= 3; id++)
            game.Values[id] = new string('a', valueLength);

        game.Tick();
        var full = game.Transport.Packets.Select(entry => Assert.IsType<NetworkSyncObjectsV2>(entry.Message));
        Assert.Equal(reliableGroups, full.Select(message => message.Packet.Records.Count));

        game.Tick();
        Assert.Equal(3, Assert.Single(game.PeriodicPackets()).Records.Count);
    }

    [Fact]
    public async Task SmallFinalFragmentDoesNotReplaceLargestAcceptedGrouping()
    {
        var game = await Game.Start();
        game.Tick();
        game.Values[1] = new string('a', 200);
        game.Values[2] = new string('b', 200);
        game.Tick(); // Learn a size that fits two objects.
        game.Values[3] = new string('c', 200);
        game.Transport.Packets.Clear();
        game.Tick();
        Assert.Equal(new[] { 2, 1 }, game.PeriodicPackets().Select(packet => packet.Records.Count));

        game.Transport.Packets.Clear();
        game.Tick();
        Assert.Equal(new[] { 2, 1 }, game.PeriodicPackets().Select(packet => packet.Records.Count));
    }

    [Fact]
    public async Task NewlyVisibleObjectKeepsPriorityAcrossSkippedOpportunity()
    {
        var game = await Game.Start(1);
        game.Values[1] = new string('a', 500);
        game.Visible[1] = 100;
        game.Tick();

        var release = new TaskCompletionSource();
        game.Transport.HoldPeriodic = release.Task;
        game.Tick();
        game.Values[2] = new string('b', 500);
        game.Visible[2] = 1;
        game.Transport.Packets.Clear();
        game.Tick();
        Assert.Empty(game.PeriodicPackets());

        game.Values[2] = new string('c', 500);
        game.Transport.HoldPeriodic = null;
        var pending = game.PendingSnapshot();
        release.SetResult();
        await pending;
        game.Tick();

        var newest = Assert.Single(Assert.Single(game.PeriodicPackets()).Records);
        Assert.Equal(2u, newest.Id);
        Assert.Equal(game.Values[2], System.Text.Json.JsonSerializer.Deserialize<string>(newest.Value));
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
                && objects.Packet.Reliable && objects.Packet.Records.Any(record => record.Id == 2));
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

    [Theory]
    [InlineData("leave and rejoin")]
    [InlineData("new session")]
    [InlineData("disconnect then ping")]
    [InlineData("disconnect then input")]
    [InlineData("epoch change")]
    public async Task MembershipAndEpochChangesSendAllVisibleObjectsReliably(string transition)
    {
        var game = await Game.Start(1);
        game.Values[2] = "two";
        game.Values[3] = "hidden";
        game.Visible[1] = 1;
        game.Visible[2] = 1;
        game.Tick();
        var originalEpoch = AssertReliableFull(game.Transport);
        game.Transport.Packets.Clear();
        game.Tick();
        Assert.NotEmpty(game.PeriodicPackets());
        var previous = game.Transport;
        previous.Packets.Clear();

        switch (transition)
        {
            case "leave and rejoin":
                await game.Leave("actor");
                await game.Join("actor");
                break;
            case "new session":
                await game.Join("actor");
                break;
            case "disconnect then ping":
            case "disconnect then input":
                await game.Disconnect();
                game.Tick();
                Assert.Empty(previous.Packets);
                game.ReplaceTransport();
                if (transition == "disconnect then ping")
                    game.Ping();
                else
                    game.Input(target: 4);
                break;
        }

        game.Values[1] = "changed";
        game.Tick(transition == "epoch change" ? TimeSpan.FromSeconds(30) : null);
        var epoch = AssertReliableFull(game.Transport, expectedFirst: "changed");
        if (transition == "epoch change")
            Assert.True(epoch > originalEpoch);
        else
            Assert.Equal(originalEpoch, epoch);
        if (game.Transport != previous)
            Assert.Empty(previous.Packets);

        game.Transport.Packets.Clear();
        game.Tick();
        Assert.Equal(2, Assert.Single(game.PeriodicPackets()).Records.Count);
    }

    private static ulong AssertReliableFull(Transport transport, string expectedFirst = "one")
    {
        var snapshots = transport.Packets.Where(entry => entry.Message is NetworkSyncObjectsV2).ToArray();
        Assert.NotEmpty(snapshots);
        Assert.All(snapshots, entry => Assert.Null(entry.Channel));
        var packets = snapshots.Select(entry => Assert.IsType<NetworkSyncObjectsV2>(entry.Message).Packet).ToArray();
        Assert.Equal(0, packets[0].Index);
        Assert.Equal(new (uint, string?)[] { (1u, expectedFirst), (2u, "two") }, packets.SelectMany(packet => packet.Records)
            .OrderBy(record => record.Id)
            .Select(record => (record.Id, System.Text.Json.JsonSerializer.Deserialize<string>(record.Value))));
        return Assert.Single(packets.Select(packet => packet.Epoch).Distinct());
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
        Assert.Throws<ArgumentException>(() => game.Tick());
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

    [Theory]
    [InlineData(false, 9UL)]
    [InlineData(true, 10UL)]
    public async Task RejectedFirstFragmentKeepsLatestFeedbackForQueuedRemoval(bool newInput, ulong expected)
    {
        var game = await Game.Start();
        game.Tick();
        game.Input(target: 2);
        var rejection = new TaskCompletionSource();
        game.Transport.HoldPeriodic = rejection.Task;
        game.Tick();

        if (newInput)
            game.Input(target: 3, t1Us: 10);
        game.Values.Remove(1);
        game.Tick();
        var pending = game.PendingSnapshot();
        rejection.SetException(new Systems.Zlink.ZlinkSubmitException(
            Systems.Zlink.ZlinkSubmitException.ErrorCode.NotConnected));
        await pending;

        var removal = Assert.Single(game.Transport.Packets.Select(entry => entry.Message)
            .OfType<NetworkSyncObjectsV2>().Where(message => message.Packet.Removed.Count != 0));
        Assert.Equal(expected, removal.Packet.Feedback?.Input?.T1Us);
        game.Transport.HoldPeriodic = null;
        game.Values[1] = "new";
        game.Tick();
        Assert.Null(game.PeriodicPackets().Last().Feedback?.Input);
    }

    [Fact]
    public async Task QueuedRemovalRecordsWhenItWasSubmitted()
    {
        var game = await Game.Start();
        game.Values[2] = "two";
        game.Tick();
        var periodic = new TaskCompletionSource();
        game.Transport.HoldPeriodic = periodic.Task;
        game.Tick();
        game.Values.Remove(2);
        var deletion = new TaskCompletionSource();
        var deletionSubmitted = new TaskCompletionSource();
        game.Transport.HoldDeletion = deletion.Task;
        game.Transport.DeletionSubmitted = deletionSubmitted;
        game.Tick();

        game.Advance(TimeSpan.FromMilliseconds(10));
        var submittedAt = game.Now;
        periodic.SetResult();
        await deletionSubmitted.Task;
        game.Advance(TimeSpan.FromMilliseconds(10));
        deletion.SetResult();
        await game.PendingSnapshot();
        game.Tick();

        Assert.Equal(submittedAt, game.SentTimestamp(3));
    }

    [Fact]
    public async Task FailedRecipientSendDoesNotCloseSpotOrPreventOtherSends()
    {
        var game = await Game.Start();
        var second = await game.Join("second");
        game.Tick();

        var rejection = new TaskCompletionSource();
        game.Transport.HoldPeriodic = rejection.Task;
        game.Tick();
        var completion = game.PendingSnapshot();
        rejection.SetException(new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected));
        await completion;

        game.Tick();
        Assert.DoesNotContain("CloseAsync", FakeProxy.CallsOf(game.Context));
        Assert.Contains(second.Packets, entry => entry.Message is NetworkSyncObjectsV2 objects
            && objects.Packet.Tick == 3);
    }

    [Fact]
    public async Task RejectedInitialFragmentRetriesFullStateWithoutRebinding()
    {
        var game = await Game.Start();
        game.Values[2] = "two";
        game.Transport.RejectNextReliable = true;
        game.Tick();
        Assert.Empty(game.Transport.Packets);

        game.Values[1] = "changed";
        game.Tick();
        AssertReliableFull(game.Transport, expectedFirst: "changed");
        game.Transport.Packets.Clear();
        game.Tick();
        Assert.NotEmpty(game.PeriodicPackets());
    }

    [Fact]
    public async Task MissingWireCodecFailsOnFirstSendAndClosesSpot()
    {
        var game = await Game.Start();
        game.Transport.UseJsonFallback = true;
        var error = Assert.Throws<InvalidOperationException>(() => game.Tick());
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
        public bool RejectNextReliable { get; set; }
        public int UnreliableLimit { get; set; } = 890;
        public Task? HoldDeletion { get; set; }
        public TaskCompletionSource? DeletionSubmitted { get; set; }
        public Task? HoldPeriodic { get; set; }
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
                    && objects.Packet.Records.Sum(record => record.Value.Length + 6) + 120 > transport.UnreliableLimit)
                    return ValueTask.FromException((Exception)Activator.CreateInstance(typeof(Systems.Zlink.ZlinkSubmitException),
                        BindingFlags.NonPublic | BindingFlags.Instance, null,
                        [Systems.Zlink.ZlinkSubmitException.ErrorCode.InvalidArgument, 90], null)!);

                if (!_channel.HasValue && transport.RejectNextReliable)
                {
                    transport.RejectNextReliable = false;
                    return ValueTask.FromException(new Systems.Zlink.ZlinkSubmitException(
                        Systems.Zlink.ZlinkSubmitException.ErrorCode.NotConnected));
                }

                transport.Packets.Add((_channel, FakeProxy.CopyMessage(message)));
                if (_channel.HasValue && transport.HoldPeriodic is { } periodic)
                    return new ValueTask(periodic);
                if (message is NetworkSyncObjectsV2 packet && packet.Packet.Removed.Count != 0)
                {
                    transport.DeletionSubmitted?.SetResult();
                    if (transport.HoldDeletion is { } hold)
                        return new ValueTask(hold);
                }
                return ValueTask.CompletedTask;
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
        public Dictionary<uint, float>? SecondVisible { get; set; }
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
            transports[id] = transport;
            await ((IZLinkSpotActorMembershipLifecycle<IZLinkActor>)this).OnJoinedActorAsync(Actor(id), default);
            return transport;
        }

        internal ValueTask Leave(string id) =>
            ((IZLinkSpotActorMembershipLifecycle<IZLinkActor>)this).OnLeaveActorAsync(Actor(id), default);

        internal ValueTask Disconnect() =>
            ((IZLinkSpotActorMembershipLifecycle<IZLinkActor>)this).OnDisconnectActorAsync(Actor("actor"), default);

        internal void ReplaceTransport() => transports["actor"] = new();

        internal void Ping()
        {
            var receive = typeof(NetworkSyncSpot<Game, IZLinkActor, int, int, string>)
                .GetMethod("ReceivePing", BindingFlags.Instance | BindingFlags.NonPublic)!;
            receive.Invoke(this, [Actor("actor"), new NetworkSyncPingV1("match", 1, 9)]);
        }

        private static IZLinkActor Actor(string id) => FakeProxy.Make<IZLinkActor>(
            ("get_Context", FakeProxy.Make<IZLinkActorContext>(("get_ActorId", id))));

        internal void Input(ulong target, ulong t1Us = 9)
        {
            var receive = typeof(NetworkSyncSpot<Game, IZLinkActor, int, int, string>)
                .GetMethod("ReceiveInput", BindingFlags.Instance | BindingFlags.NonPublic)!;
            receive.Invoke(this, [Actor("actor"), new NetworkSyncInputV1<int, int>("match", 1, target, t1Us, 1, [])]);
        }

        public void Tick(TimeSpan? elapsed = null)
        {
            clock.Advance(elapsed ?? TimeSpan.FromMilliseconds(50));
            OnTimer.Invoke(this, BindingFlags.DoNotWrapExceptions, null, null, null);
        }

        public long Now => clock.GetTimestamp();

        public void Advance(TimeSpan elapsed) => clock.Advance(elapsed);

        private SnapshotRecipient Recipient =>
            ((Dictionary<string, SnapshotRecipient>)typeof(NetworkSyncSpot<Game, IZLinkActor, int, int, string>)
                .GetField("_recipients", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(this)!)["actor"];

        internal Task PendingSnapshot() =>
            (Task)typeof(SnapshotRecipient).GetField("_tail", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(Recipient)!;

        internal void ObserveRecipient() => Recipient.Observe();

        internal int PendingDeletionIds() =>
            ((System.Collections.IDictionary)typeof(NetworkSyncSpot<Game, IZLinkActor, int, int, string>)
                .GetField("_deletions", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(this)!).Count;

        internal long SentTimestamp(long tick) =>
            ((Dictionary<long, long>)typeof(RewindValidator).GetField("_sentTicks", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(Recipient.Rewind)!)[tick];

        internal IEnumerable<Zlink.NetworkSync.Wire.ObjectPacket> PeriodicPackets() => Transport.Packets
            .Where(packet => packet.Channel.HasValue)
            .Select(packet => Assert.IsType<NetworkSyncObjectsV2>(packet.Message).Packet);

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
            if (Invalid?.StartsWith("priority-", StringComparison.Ordinal) == true)
                writer.Put(new(99), "priority", InvalidValue(Invalid));
        }

        public void Select(string actorId, NetworkSyncObjectView<string> objects, NetworkSyncInterestWriter interest)
        {
            var visible = actorId == "second" ? SecondVisible ?? Visible : Visible;
            if (visible.Count == 0)
                foreach (var id in Values.Keys)
                    interest.Show(new(id));
            else
                foreach (var (id, score) in visible)
                    interest.Show(new(id), score);
            if (Invalid?.StartsWith("weight-", StringComparison.Ordinal) == true)
                interest.Show(new(1), InvalidValue(Invalid));
            if (Invalid == "weight-and-id")
                interest.Show(new(999), float.NaN);
        }

        private static float InvalidValue(string invalid) => invalid switch
        {
            "priority-nan" or "weight-nan" => float.NaN,
            "priority-negative-infinity" or "weight-negative-infinity" => float.NegativeInfinity,
            "priority-negative" or "weight-negative" => -1,
            "priority-zero" or "weight-zero" => 0,
            _ => float.PositiveInfinity,
        };
    }
}
