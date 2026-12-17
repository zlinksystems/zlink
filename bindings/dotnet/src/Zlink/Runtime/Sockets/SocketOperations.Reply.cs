// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;
using Systems.Zlink.Runtime.Sockets.Internal;

namespace Systems.Zlink;

internal sealed class RouterReplyOperation(SocketKernel kernel, RoutingId peerRid,
    ReplyToken replyToken) : MultipartOperation, ReplyOperation, ReplySubmitOperation
{
    private OperationSubmissionGuard _submission;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ReplySubmitOperation Message(Message message)
    {
        EnsureNotSubmitted();
        Parts.Add(message);
        return this;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Submit()
    {
        EnsureReady();
        kernel.SendReplyCore(peerRid, replyToken, this);
        _submission.MarkSubmittedAfterValidation();
    }

    private void EnsureReady()
    {
        EnsureNotSubmitted();
        Parts.EnsureNotEmpty();
    }

    private void EnsureNotSubmitted()
    {
        _submission.EnsureNotSubmitted();
    }
}
