// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;

namespace Systems.Zlink;

internal sealed class DealerRequestOperation : MultipartOperation, RequestOperation,
    RequestSubmitOperation
{
    private readonly DealerSocket _socket;
    private OperationSubmissionGuard _submission;
    private TimeSpan _timeout;

    internal DealerRequestOperation(DealerSocket socket)
    {
        _socket = socket;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public RequestSubmitOperation Message(Message message)
    {
        EnsureNotSubmitted();
        Parts.Add(message);
        return this;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public RequestSubmitOperation Timeout(TimeSpan timeout)
    {
        EnsureNotSubmitted();
        _timeout = timeout;
        return this;
    }

    public RequestSubmission Async(
        CancellationToken ct = default)
    {
        EnsureNotSubmitted();
        Parts.EnsureNotEmpty();
        _submission.MarkSubmittedAfterValidation();
        return _socket.RequestCore(this, _timeout, ct);
    }

    public IReadOnlyList<Message> Submit()
    {
        EnsureReadyToSubmit();
        return _socket.RequestCore(this, _timeout);
    }

    private void EnsureReadyToSubmit()
    {
        EnsureNotSubmitted();
        Parts.EnsureNotEmpty();
        _submission.MarkSubmittedAfterValidation();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void EnsureNotSubmitted()
    {
        _submission.EnsureNotSubmitted();
    }
}

internal sealed class RouterPeerRequestOperation : MultipartOperation, RequestOperation,
    RequestSubmitOperation
{
    private readonly RoutingId _peerRid;
    private readonly RouterSocket _socket;
    private OperationSubmissionGuard _submission;
    private TimeSpan _timeout;

    internal RouterPeerRequestOperation(RouterSocket socket,
        RoutingId peerRid)
    {
        _socket = socket;
        _peerRid = peerRid;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public RequestSubmitOperation Message(Message message)
    {
        EnsureNotSubmitted();
        Parts.Add(message);
        return this;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public RequestSubmitOperation Timeout(TimeSpan timeout)
    {
        EnsureNotSubmitted();
        _timeout = timeout;
        return this;
    }

    public RequestSubmission Async(
        CancellationToken ct = default)
    {
        EnsureNotSubmitted();
        Parts.EnsureNotEmpty();
        _submission.MarkSubmittedAfterValidation();
        return _socket.RequestCore(_peerRid, this, _timeout, ct);
    }

    public IReadOnlyList<Message> Submit()
    {
        EnsureReadyToSubmit();
        return _socket.RequestCore(_peerRid, this, _timeout);
    }

    private void EnsureReadyToSubmit()
    {
        EnsureNotSubmitted();
        Parts.EnsureNotEmpty();
        _submission.MarkSubmittedAfterValidation();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void EnsureNotSubmitted()
    {
        _submission.EnsureNotSubmitted();
    }
}
