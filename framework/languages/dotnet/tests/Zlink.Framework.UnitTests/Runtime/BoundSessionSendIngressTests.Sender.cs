using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;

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

        await fixture.SendToRawAsync(
            BoundSessionSendFixture.Record(
                "actor-a",
                1,
                RoutingId.From(Convert.FromHexString("647374")),
                2,
                3,
                4,
                5,
                channel
            ),
            frame
        );
        var received = await fixture.ReceiveFromNodeAsync();

        Assert.Equal(2, received.Length);
        Assert.Equal(GoldenHead("canonical", name), received[0]);
        Assert.True(
            ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(
                Message.From(received[1]),
                out var parts
            )
        );
        Assert.Equal(frame, Assert.Single(parts).ToArray());
        ZLinkMessageParts.DisposeAll(parts);
    }

    private sealed partial class RawIngressFixture
    {
        internal Task SendToRawAsync(ServiceWireCodec.BoundSessionSend36 record, byte[] frame) =>
            _node
                .SendBoundSessionDirectAsync(_rawRid, record, frame, CancellationToken.None)
                .AsTask();

        internal async Task<byte[][]> ReceiveFromNodeAsync()
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            // One record is two frames: the head, then the payload frame. Mesh
            // control records that precede it on the connection are skipped.
            var frames = new List<byte[]>();
            var head = -1;
            while (head < 0 || frames.Count < head + 2)
            {
                using var received = Received.Create();
                if (_raw.Recv(received, RecvFlags.DontWait))
                    for (var index = 0; index < received.Parts.Count; index++)
                    {
                        var frame = received.Parts[index].ToArray();
                        if (
                            head < 0
                            && frame
                                is [
                                    0x5A,
                                    0x4D,
                                    0x01,
                                    (byte)ServiceWireConstants.Command.BoundSessionSend,
                                    ..,
                                ]
                        )
                            head = frames.Count;
                        frames.Add(frame);
                    }
                else
                    await Task.Delay(10, deadline.Token);
            }
            return [frames[head], frames[head + 1]];
        }
    }
}
