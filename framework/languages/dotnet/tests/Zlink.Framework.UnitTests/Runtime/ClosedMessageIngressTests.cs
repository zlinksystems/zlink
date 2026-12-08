using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ClosedMessageIngressTests
{
    [Fact]
    public void EnvelopeCodec_RejectsClosedMessage()
    {
        using var message = ClosedMessage();

        Assert.Throws<ObjectDisposedException>(() =>
            ZLinkEnvelopeCodec.EncodeBody(message, typeof(Message), null)
        );
    }

    [Fact]
    public void LiveEmptyMessage_IsNotRejectedAsClosedAtApplicationIngress()
    {
        using var message = Message.From(Array.Empty<byte>());
        var follower = new ZLinkActorMessageFollower(null!);

        Assert.Equal(1, message.RefCount);
        Assert.Equal(0, message.Size);
        var codecError = Record.Exception(() =>
        {
            _ = ZLinkEnvelopeCodec.EncodeBody(message, typeof(Message), null);
        });
        var followerError = Record.Exception(() =>
        {
            _ = follower.EnqueueTracked(default, default, default, 0, 0, default, default, message);
        });

        Assert.False(codecError is ObjectDisposedException);
        Assert.False(followerError is ObjectDisposedException);
    }

    [Fact]
    public async Task SpotDispatch_RejectsClosedMessagesBeforeAdmission()
    {
        using var message = ClosedMessage();
        var submitter = new ZLinkSpotActorDispatchSubmitter(null!, null!, null!);

        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await submitter.Async(
                null!,
                null!,
                default,
                message,
                null!,
                null!,
                CancellationToken.None,
                null!
            )
        );
        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await submitter.SubmitForReplyAsync(
                null!,
                null!,
                default,
                message,
                null!,
                null!,
                CancellationToken.None,
                null!
            )
        );
    }

    [Fact]
    public async Task MessageFollower_RejectsClosedIngressWithoutTakingOwnership()
    {
        using var closed = ClosedMessage();
        using var livePart = Message.From("live");
        var follower = new ZLinkActorMessageFollower(null!);

        Assert.Throws<ObjectDisposedException>(() =>
        {
            _ = follower.EnqueueTracked(default, default, default, 0, 0, default, default, closed);
        });
        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await follower.TryCompleteLocalDirectReplyAsync(
                "actor",
                0,
                ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                "capability",
                new[] { livePart, closed },
                CancellationToken.None
            )
        );

        Assert.Equal(1, livePart.RefCount);
    }

    private static Message ClosedMessage()
    {
        var message = Message.From("closed");
        message.Dispose();
        return message;
    }
}
