using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.NetworkSync.Simulation;

namespace Zlink.NetworkSync.Server.Tests;

public sealed class SnapshotDeliveryTests
{
    [Fact]
    public void FirstFullAndRebindAreReliableWhilePeriodicFullUsesSnapshotChannel()
    {
        var session = new RecordingSession();
        var time = new ManualTime();
        var recipient = new SnapshotRecipient<string>("actor", session, NullLogger.Instance,
            new("match", time.TimestampFrequency, 60, TimeSpan.FromSeconds(1)), 50_000, null, 60);

        void Flush(long tick)
        {
            recipient.Replace(new(1, tick, time.GetTimestamp()), "state", null);
            recipient.Flush("match", 16_667, time);
        }

        Flush(1);
        Flush(2);
        recipient.Rebind(session);
        Flush(3);
        Flush(4);

        Assert.Equal(new byte?[] { null, 1, null, 1 }, session.Channels);
    }

    [Fact]
    public void NewerAckWinsAndOnlyNewerNullTriggersReliableFull()
    {
        var session = new RecordingSession();
        var time = new ManualTime();
        var recipient = new SnapshotRecipient<string>("actor", session, NullLogger.Instance,
            new("match", time.TimestampFrequency, 60, TimeSpan.FromSeconds(1)), 50_000,
            new SnapshotDelta<string, int>(new SmallerDelta()), 60);

        void Flush(long tick, long epoch = 1)
        {
            recipient.Replace(new(epoch, tick, time.GetTimestamp()), "state", null);
            recipient.Flush("match", 16_667, time);
        }

        Flush(1);
        recipient.Acknowledge(1, 12, 1);
        recipient.Acknowledge(1, 11, null);
        recipient.Acknowledge(1, 12, null);
        Flush(2);
        Assert.IsType<NetworkSyncDeltaSnapshotV1<int>>(session.Messages[^1]);
        Assert.Equal((byte?)1, session.Channels[^1]);

        recipient.Acknowledge(1, 13, null);
        Flush(3);
        Assert.IsType<NetworkSyncSnapshotV1<string>>(session.Messages[^1]);
        Assert.Null(session.Channels[^1]);

        recipient.Acknowledge(1, 14, null);
        Flush(4);
        Assert.Equal((byte?)1, session.Channels[^1]);

        Flush(0, epoch: 2);
        Assert.IsType<NetworkSyncSnapshotV1<string>>(session.Messages[^1]);
        Assert.Null(session.Channels[^1]);
    }

    [Theory]
    [InlineData(890, false)]
    [InlineData(891, true)]
    public async Task UnreliableBodyOverLimitFallsBackAndCountsTheSnapshot(int bytes, bool fallback)
    {
        var session = new RecordingSession { UnreliableBodyBytes = bytes };
        long count = 0;
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (instrument.Name == "zlink.network_sync.snapshots.oversize_reliable")
                    meterListener.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => count += value);
        listener.Start();

        await SnapshotRecipient<string>.SubmitSnapshot(session, "state");

        Assert.Equal(fallback ? new byte?[] { 1, null } : [1], session.Channels);
        Assert.Equal(fallback ? 1L : 0L, count);
    }

    private sealed class SmallerDelta : INetworkSyncDeltaEncoder<string, int>
    {
        public int Diff(string baseline, string current) => 1;
    }

    private sealed class RecordingSession : IZLinkBoundSession
    {
        public List<byte?> Channels { get; } = [];
        public List<object?> Messages { get; } = [];
        public int UnreliableBodyBytes { get; init; }

        public ValueTask DisconnectAsync(CancellationToken cancellationToken = default) => default;

        public IZLinkBoundSessionSendCall Send<T>(T message) => new Call(this, message);

        private sealed class Call(RecordingSession session, object? message) : IZLinkBoundSessionSendCall
        {
            private byte? _channel;

            public IZLinkBoundSessionSendCall Unreliable(byte channel)
            {
                _channel = channel;
                return this;
            }

            public IZLinkBoundSessionSendCall Metadata(string key, string value) => throw new NotSupportedException();
            public IZLinkBoundSessionSendCall Metadata(ZLinkMessageMetadata metadata) => throw new NotSupportedException();

            public ValueTask Async()
            {
                session.Channels.Add(_channel);
                session.Messages.Add(message);
                if (_channel is not null && session.UnreliableBodyBytes > 890)
                    throw new ArgumentOutOfRangeException("body", session.UnreliableBodyBytes, "UDP body limit.");
                return default;
            }
        }
    }
}
