using System.Diagnostics.Metrics;
using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class BoundSessionSendIngressTests
{
    // The Actor owner's head frame is the golden canonical one, byte for byte
    // (the unreliable record carries flag 0x10 and the channel u8 after
    // expectedBindingGeneration).
    [Theory]
    [InlineData("reliable", null)]
    [InlineData("unreliableChannel0", (byte)0)]
    [InlineData("unreliableChannel255", (byte)255)]
    public async Task Actor_owner_head_frame_is_byte_exact_with_the_golden_canonical(
        string name,
        byte? channel
    )
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var frame = new byte[] { 9, 8, 7 };

        var record = BoundSessionSendFixture.Record(
            "actor-a",
            1,
            RoutingId.From(Convert.FromHexString("647374")),
            2,
            3,
            4,
            5,
            channel
        );
        record.PayloadDescriptor = new Pb.PayloadDescriptor
        {
            PacketName = "Ping",
            ContentType = "application/json",
        };
        await fixture.SendToRawAsync(record, frame);
        var received = await fixture.ReceiveFromNodeAsync();

        Assert.Equal(GoldenHead("canonical", name, frameworkPayload: false), received.Head);
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(received.Payload, out var parts)
        );
        Assert.Equal(frame, Assert.Single(parts).ToArray());
        ZLinkMessageParts.DisposeAll(parts);
    }

    [Fact]
    public async Task Direct_async_push_does_not_overtake_an_earlier_sync_push_for_the_same_actor()
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        await fixture.AssertMixedSendOrderAsync();
    }

    [Fact]
    public async Task Closed_mesh_rejects_bound_session_submissions_in_both_modes()
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        await fixture.AssertClosedBoundSessionSendAsync();
    }

    [Fact]
    public async Task Sync_push_accepted_before_mesh_closes_records_one_drop()
    {
        var observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var drops = 0L;
        using var metrics = new MeterListener();
        metrics.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Name == "zlink.mesh_node.messages.dropped")
                listener.EnableMeasurementEvents(instrument);
        };
        metrics.SetMeasurementEventCallback<long>(
            (_, value, tags, _) =>
            {
                var mesh = false;
                var reason = false;
                foreach (var tag in tags)
                {
                    mesh |= tag is { Key: "mesh_name", Value: "bound-send" };
                    reason |= tag is { Key: "reason", Value: "shutdown" };
                }
                if (mesh && reason)
                {
                    Interlocked.Add(ref drops, value);
                    observed.TrySetResult();
                }
            }
        );
        metrics.Start();

        await using (var fixture = await RawIngressFixture.StartAsync())
        {
            await fixture.CloseMeshAfterSyncPushAdmissionAsync();
            await observed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        Assert.Equal(1L, Volatile.Read(ref drops));
    }

    private sealed partial class RawIngressFixture
    {
        internal async Task AssertClosedBoundSessionSendAsync()
        {
            var record = BoundSessionSendFixture.Record(
                "actor-a",
                1,
                _node.RoutingId,
                2,
                3,
                4,
                5,
                null
            );
            _node.CloseSubmissions();
            var sync = _node.SendBoundSession(
                _rawRid,
                record,
                SampleStreamFrame,
                CancellationToken.None,
                default
            );
            var asyncFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                SendToRawAsync(record, SampleStreamFrame)
            );

            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, asyncFailure.Kind);
            Assert.Equal(SubmitResult.Terminated, sync);
        }

        internal async Task CloseMeshAfterSyncPushAdmissionAsync()
        {
            await Task.Factory.StartNew(
                () =>
                {
                    var record = BoundSessionSendFixture.Record(
                        "actor-a",
                        1,
                        _node.RoutingId,
                        2,
                        3,
                        4,
                        5,
                        null
                    );
                    Assert.Equal(
                        SubmitResult.Ok,
                        _node.SendBoundSession(
                            _rawRid,
                            record,
                            SampleStreamFrame,
                            CancellationToken.None,
                            default
                        )
                    );
                    _node.CloseSubmissions();
                },
                CancellationToken.None,
                TaskCreationOptions.None,
                _node._routedSubmitScheduler.ExclusiveScheduler
            );
        }

        internal async Task AssertMixedSendOrderAsync()
        {
            var entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var release = new ManualResetEventSlim();
            var blocker = Task.Factory.StartNew(
                () =>
                {
                    entered.SetResult();
                    Assert.True(release.Wait(TimeSpan.FromSeconds(10)));
                },
                CancellationToken.None,
                TaskCreationOptions.None,
                _node._routedSubmitScheduler.ExclusiveScheduler
            );
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await entered.Task.WaitAsync(deadline.Token);

            var reliable = BoundSessionSendFixture.Record(
                "actor-a",
                1,
                _node.RoutingId,
                2,
                3,
                4,
                5,
                null
            );
            var unreliable = BoundSessionSendFixture.Record(
                "actor-a",
                1,
                _node.RoutingId,
                2,
                3,
                4,
                5,
                9
            );
            Task send = Task.CompletedTask;
            Task<(byte[] Head, byte[] Payload)> first = Task.FromResult(
                (Array.Empty<byte>(), Array.Empty<byte>())
            );
            try
            {
                Assert.Equal(
                    SubmitResult.Ok,
                    _node.SendBoundSession(
                        _rawRid,
                        reliable,
                        SampleStreamFrame,
                        CancellationToken.None,
                        default
                    )
                );
                send = SendToRawAsync(unreliable, SampleStreamFrame);
                first = ReceiveFromNodeAsync();
                // Give a submission that bypasses the routed scheduler time to arrive.
                // An ordered implementation can first submit when the blocker leaves.
                await Task.WhenAny(first, Task.Delay(TimeSpan.FromSeconds(1)));
            }
            finally
            {
                release.Set();
                await blocker;
            }
            await send.WaitAsync(deadline.Token);
            var firstWire = await first;
            Assert.Equal(
                new Pb.ServiceRecord { BoundSessionSend = reliable }.ToByteArray(),
                firstWire.Head
            );
            var secondWire = await ReceiveFromNodeAsync();
            Assert.Equal(
                new Pb.ServiceRecord { BoundSessionSend = unreliable }.ToByteArray(),
                secondWire.Head
            );
        }

        internal Task SendToRawAsync(Pb.BoundSessionSend record, byte[] frame) =>
            _node
                .SendBoundSessionDirectAsync(
                    _rawRid,
                    record,
                    frame,
                    CancellationToken.None,
                    default
                )
                .AsTask();

        internal async Task<(byte[] Head, byte[] Payload)> ReceiveFromNodeAsync()
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (true)
            {
                using var received = Received.Create();
                if (_raw.Recv(received, RecvFlags.DontWait))
                {
                    Assert.True(
                        ZLinkRecordCodec.TryRead(
                            received.Parts,
                            ZLinkRecordKind.Service,
                            out var record
                        )
                    );
                    if (Pb.ServiceRecord.Parser.ParseFrom(record.Head).BoundSessionSend is not null)
                        return (record.Head.ToArray(), record.Payload.ToArray());
                }
                else
                    await Task.Delay(10, deadline.Token);
            }
        }
    }
}
