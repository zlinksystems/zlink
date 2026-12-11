using Systems.Zlink.Framework.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed partial class BoundSessionSendIngressTests
{
    /// <summary>
    /// 04-session/02-session-actor-binding.en.md:331-334 (spec d289ff0ad8): the payload of an
    /// unreliable (0x10) push holds exactly one STREAM frame, any other count is a protocol
    /// error. A reliable push still has its parts concatenated.
    /// </summary>
    [Fact]
    public async Task Unreliable_record_with_two_payload_parts_is_a_protocol_error()
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var arrived = new System.Collections.Concurrent.ConcurrentQueue<byte[]>();
        var next = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.OnBoundSessionSend(
            (_, _, frame) =>
            {
                arrived.Enqueue(frame);
                next.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        var before = fixture.ProtocolErrors;

        await fixture.SendPartsAsync(GoldenHead("canonical", "unreliableChannel0"), [1], [2, 3]);
        await fixture.WaitProtocolErrorsAsync(before + 1);
        // Pushes run in ingress order: the next record reaching the handler shows that the
        // rejected one did not.
        await fixture.SendPartsAsync(GoldenHead("canonical", "reliable"), [9]);
        await next.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(before + 1, fixture.ProtocolErrors);
        Assert.Equal(new byte[] { 9 }, Assert.Single(arrived));
    }

    [Fact]
    public async Task Reliable_record_with_two_payload_parts_is_concatenated()
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var received = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        fixture.OnBoundSessionSend(
            (_, _, frame) =>
            {
                received.TrySetResult(frame);
                return ValueTask.CompletedTask;
            }
        );
        var before = fixture.ProtocolErrors;

        await fixture.SendPartsAsync(GoldenHead("canonical", "reliable"), [1], [2, 3]);

        Assert.Equal(
            new byte[] { 1, 2, 3 },
            await received.Task.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(before, fixture.ProtocolErrors);
    }

    [Fact]
    public async Task Unreliable_record_with_compressed_stream_frame_is_a_protocol_error()
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var arrived = new System.Collections.Concurrent.ConcurrentQueue<byte[]>();
        var next = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.OnBoundSessionSend(
            (_, _, frame) =>
            {
                arrived.Enqueue(frame);
                next.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        var before = fixture.ProtocolErrors;

        await fixture.SendPartsAsync(
            GoldenHead("canonical", "unreliableChannel0"),
            CompressedStreamFrame()
        );
        await fixture.WaitProtocolErrorsAsync(before + 1);
        await fixture.SendPartsAsync(GoldenHead("canonical", "reliable"), [9]);
        await next.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(before + 1, fixture.ProtocolErrors);
        Assert.Equal(new byte[] { 9 }, Assert.Single(arrived));
    }

    public static TheoryData<string> UndecodableStreamFrames =>
        new() { "not-a-frame", "bad-header" };

    // 02-session-actor-binding.en.md:331-336: a part that is not a decodable STREAM frame is
    // not the one frame an unreliable push carries, so it is a protocol error, and a header
    // decode failure stays inside ingress (the next record is still delivered).
    [Theory]
    [MemberData(nameof(UndecodableStreamFrames))]
    public async Task Unreliable_record_with_undecodable_stream_frame_is_a_protocol_error(
        string shape
    )
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var arrived = new System.Collections.Concurrent.ConcurrentQueue<byte[]>();
        var next = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.OnBoundSessionSend(
            (_, _, frame) =>
            {
                arrived.Enqueue(frame);
                next.TrySetResult();
                return ValueTask.CompletedTask;
            }
        );
        var before = fixture.ProtocolErrors;
        byte[] part =
            shape == "not-a-frame"
                ? [0xff, 0xff, 0xff, 0xff, 0x01]
                : ZLinkStreamFrameCodec.Encode(new byte[] { 0x00, 0x00, 0x00, 0x00 }, [1]);

        await fixture.SendPartsAsync(GoldenHead("canonical", "unreliableChannel0"), part);
        await fixture.WaitProtocolErrorsAsync(before + 1);
        await fixture.SendPartsAsync(GoldenHead("canonical", "reliable"), [9]);
        await next.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(before + 1, fixture.ProtocolErrors);
        Assert.Equal(new byte[] { 9 }, Assert.Single(arrived));
    }

    [Fact]
    public async Task Reliable_record_with_compressed_stream_frame_is_accepted()
    {
        await using var fixture = await RawIngressFixture.StartAsync();
        var received = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        fixture.OnBoundSessionSend(
            (_, _, frame) =>
            {
                received.TrySetResult(frame);
                return ValueTask.CompletedTask;
            }
        );
        var before = fixture.ProtocolErrors;
        var frame = CompressedStreamFrame();

        await fixture.SendPartsAsync(GoldenHead("canonical", "reliable"), frame);

        Assert.Equal(frame, await received.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(before, fixture.ProtocolErrors);
    }

    // A whole STREAM frame (02-session-actor-binding.en.md:331-336: the payload of an
    // unreliable push is exactly one STREAM frame). The frames use kind Send because the
    // header codec refuses to encode an Unreliable-kind header with the compressed flag
    // (ZlinkStreamHeaderCodec.ValidateUnreliable); the ingress check reads the flag of
    // whatever frame the record carries.
    internal static readonly byte[] SampleStreamFrame = StreamFrame(ZlinkStreamHeaderFlags.None);

    private static byte[] CompressedStreamFrame() =>
        StreamFrame(ZlinkStreamHeaderFlags.PayloadCompressed);

    private static byte[] StreamFrame(ZlinkStreamHeaderFlags flags)
    {
        var header = new ZlinkStreamHeader(
            ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            flags,
            null,
            "SessionPush",
            ZlinkStreamMetadata.Empty
        );
        var encodedHeader = new ZlinkStreamHeaderCodec().Encode(header);
        return ZLinkStreamFrameCodec.Encode(encodedHeader.Span, [1]);
    }

    private sealed partial class RawIngressFixture
    {
        internal async Task SendPartsAsync(byte[] head, params byte[][] parts)
        {
            using var wireHead = Message.From(head);
            using var payload = Message.From(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(
                    parts.Select(part => (ReadOnlyMemory<byte>)part).ToArray()
                )
            );
            await _raw.Send().Messages([wireHead, payload]).Async(CancellationToken.None).Admitted;
        }
    }
}
