// SPDX-License-Identifier: MPL-2.0

namespace Systems.Zlink;

/// <summary>Snapshot and admission completion for an asynchronous send.</summary>
public readonly struct SendSubmission
{
    internal SendSubmission(SubmitResult result, Task admitted)
    {
        Result = result;
        Admitted = admitted;
    }

    /// <summary>The immutable initial submit result.</summary>
    public SubmitResult Result { get; }

    /// <summary>Completes when the send is admitted to the local queue.</summary>
    public Task Admitted { get; }
}

/// <summary>
///     Snapshot, admission completion, and reply for an asynchronous request.
/// </summary>
public readonly struct RequestSubmission
{
    private readonly IWithdrawableRequest? _waiting;

    internal RequestSubmission(SubmitResult result, Task admitted,
        Task<IReadOnlyList<Message>> reply, IWithdrawableRequest? waiting = null)
    {
        _waiting = waiting;
        Result = result;
        Admitted = admitted;
        Reply = reply;
    }

    /// <summary>The immutable initial submit result.</summary>
    public SubmitResult Result { get; }

    /// <summary>Completes when the request is admitted to the local queue.</summary>
    public Task Admitted { get; }

    /// <summary>Completes with the reply after successful admission.</summary>
    public Task<IReadOnlyList<Message>> Reply { get; }

    /// <inheritdoc cref="IWithdrawableRequest.TryWithdraw" />
    internal bool TryWithdraw() => _waiting is not null && _waiting.TryWithdraw();
}

/// <summary>A request that was refused for lack of room and waits to be sent.</summary>
internal interface IWithdrawableRequest
{
    /// <summary>
    ///     True: the request has not been sent and never will be, and both of its
    ///     tasks are canceled. False: it has been sent or has ended; nothing
    ///     changes, and a reply to a sent request still arrives.
    /// </summary>
    bool TryWithdraw();
}

/// <summary>
///     Builds a multipart send: add one or more parts, then
///     <see cref="SendSubmitOperation.Submit" />.
/// </summary>
/// <remarks>
///     Submitting consumes the added <see cref="Message" /> parts. On a successful
///     submit each part's payload is moved into the transport and the managed
///     instance is left empty; reading a consumed part's payload afterward throws,
///     though disposing it stays safe and is still required to return pooled
///     instances. If the submit fails, ownership of every part is restored to the
///     caller for retry or disposal.
///     <see cref="SendSubmitOperation.Async" /> transfers the parts to the
///     operation once its initial attempt succeeds or obtains a WRITABLE wait
///     token. The request, reply, and actor-join builders in this file share the
///     successful-submit ownership model.
/// </remarks>
public interface SendOperation
{
    /// <summary>
    ///     Adds the first message part. The part is consumed on a successful
    ///     submit; see <see cref="SendOperation" /> for the ownership contract.
    /// </summary>
    SendSubmitOperation Message(Message message);
}

/// <summary>
///     Accepts further parts and the blocking or awaitable terminal of a send
///     builder.
/// </summary>
public interface SendSubmitOperation
{
    /// <summary>
    ///     Adds another message part. The part is consumed on a successful submit;
    ///     see <see cref="SendOperation" /> for the ownership contract.
    /// </summary>
    SendSubmitOperation Message(Message message);

    /// <summary>
    ///     Blocks until Core admits the accumulated record locally.
    /// </summary>
    void Submit();

    /// <summary>
    ///     Makes non-blocking admission attempts. If Core reports backpressure,
    ///     the operation retains an exact packet snapshot, waits for the matching
    ///     <see cref="CompletionKind.Writable" /> token on <c>POLLOUT</c>, and
    ///     retries that packet. Ordinary successful SEND admission completes
    ///     immediately and produces no native completion.
    /// </summary>
    /// <remarks>
    ///     Once the initial attempt is admitted or returns a WRITABLE wait token,
    ///     this method consumes the caller's message wrappers and the operation
    ///     owns its retained packet until success, cancellation, or failure.
    /// </remarks>
    SendSubmission Async(CancellationToken cancellationToken = default);
}

/// <summary>
///     Builds a topic publish. Publish is a synchronous one-shot: the default
///     PUB contract is lossy, so a subscriber at its high-water mark has its
///     copy dropped and the publisher proceeds immediately.
/// </summary>
public interface PublishOperation
{
    /// <summary>
    ///     Adds the first message part. The part is consumed on a successful
    ///     submit; see <see cref="SendOperation" /> for the ownership contract.
    /// </summary>
    PublishSubmitOperation Message(Message message);
}

/// <summary>
///     Accepts further parts, flags, and the synchronous terminal submit of a
///     publish builder.
/// </summary>
public interface PublishSubmitOperation
{
    /// <summary>Adds another message part.</summary>
    PublishSubmitOperation Message(Message message);

    /// <summary>
    ///     Sets the flags applied at submit time, replacing any previously set
    ///     flags. The default is <see cref="SendFlags.DontWait" />; pass
    ///     <see cref="SendFlags.None" /> to wait for local admission.
    /// </summary>
    PublishSubmitOperation Flags(SendFlags flags);

    /// <summary>
    ///     Publishes the accumulated parts on the calling thread. By default the
    ///     publisher does not wait at the high-water mark. When flags are set to
    ///     <see cref="SendFlags.None" />, the call waits for local admission.
    ///     Failures throw <see cref="ZlinkSubmitException" />.
    /// </summary>
    void Submit();
}

/// <summary>Builds a non-blocking publish that reports immediate refusal.</summary>
public interface TryPublishOperation
{
    /// <summary>Adds the first message part.</summary>
    TryPublishSubmitOperation Message(Message message);
}

/// <summary>Completes a non-blocking publish attempt.</summary>
public interface TryPublishSubmitOperation
{
    /// <summary>Adds another message part.</summary>
    TryPublishSubmitOperation Message(Message message);

    /// <summary>Sets publish-specific flags.</summary>
    TryPublishSubmitOperation Flags(SendFlags flags);

    /// <summary>Returns false only for immediate publish backpressure.</summary>
    bool Submit();
}

/// <summary>
///     Builds a request: add the request parts, then call the asynchronous
///     terminal and await a reply.
/// </summary>
public interface RequestOperation
{
    /// <summary>
    ///     Adds the first request part. Ownership transfers to the asynchronous
    ///     operation when <see cref="RequestSubmitOperation.Async" /> is called.
    /// </summary>
    RequestSubmitOperation Message(Message message);
}

/// <summary>
///     Accepts further parts, timeout, and the asynchronous terminal operation of
///     a request.
/// </summary>
public interface RequestSubmitOperation
{
    /// <summary>
    ///     Adds another request part. Ownership transfers to the asynchronous
    ///     operation when <see cref="Async" /> is called.
    /// </summary>
    RequestSubmitOperation Message(Message message);

    /// <summary>
    ///     Sets how long the submit awaits a reply before the result reports
    ///     <see cref="RequestResult.TimedOut" />, replacing any previous value.
    /// </summary>
    RequestSubmitOperation Timeout(TimeSpan timeout);

    /// <summary>
    ///     Blocks until Core completes the request and returns the reply parts.
    /// </summary>
    IReadOnlyList<Message> Submit();

    /// <summary>
    ///     Attempts non-blocking admission, waits for the exact WRITABLE token
    ///     after backpressure, resubmits the same request, and returns the reply
    ///     parts after admission.
    /// </summary>
    /// <remarks>
    ///     The caller owns the returned messages and must dispose them. Calling
    ///     this method transfers all accumulated request parts to the operation.
    ///     Core retains no request payload before admission; the binding takes a
    ///     retained packet snapshot only if the first attempt is refused.
    /// </remarks>
    RequestSubmission Async(
        CancellationToken cancellationToken = default);
}

/// <summary>
///     Builds a reply to a received request: add the reply parts, then submit.
/// </summary>
public interface ReplyOperation
{
    /// <summary>
    ///     Adds the first reply part. The part is consumed on a successful submit;
    ///     see <see cref="SendOperation" /> for the ownership contract.
    /// </summary>
    ReplySubmitOperation Message(Message message);
}

/// <summary>
///     Accepts further parts and the terminal submit of a reply builder.
/// </summary>
public interface ReplySubmitOperation
{
    /// <summary>
    ///     Adds another reply part. The part is consumed on a successful submit;
    ///     see <see cref="SendOperation" /> for the ownership contract.
    /// </summary>
    ReplySubmitOperation Message(Message message);

    /// <summary>
    ///     Submits the reply. Failures throw <see cref="ZlinkException" />.
    /// </summary>
    void Submit();
}

/// <summary>
///     The outcome of a request.
/// </summary>
public enum RequestResult
{
    /// <summary>
    ///     The request succeeded and a reply was returned.
    /// </summary>
    Ok = 0,

    /// <summary>
    ///     No reply arrived within the request timeout.
    /// </summary>
    TimedOut = 101,

    /// <summary>
    ///     The target was not found.
    /// </summary>
    NotFound = 102,

    /// <summary>
    ///     The context was terminated while the request was in flight.
    /// </summary>
    Terminated = 103,

    /// <summary>
    ///     The reply violated the request/reply protocol.
    /// </summary>
    ProtocolError = 104,

    /// <summary>
    ///     An unexpected internal error occurred.
    /// </summary>
    InternalError = 105,

    /// <summary>
    ///     The responder rejected the request.
    /// </summary>
    Rejected = 106,

    /// <summary>
    ///     The request conflicted with existing state.
    /// </summary>
    Conflict = 107,

    /// <summary>
    ///     The responder was busy and could not service the request.
    /// </summary>
    Busy = 108,

    /// <summary>
    ///     No connected peer was available for the request.
    /// </summary>
    NotConnected = 109,

    /// <summary>
    ///     An argument was invalid.
    /// </summary>
    InvalidArgument = 110,

    /// <summary>
    ///     The target was in a state that does not allow the request.
    /// </summary>
    InvalidState = 111,

    /// <summary>
    ///     The request is not supported.
    /// </summary>
    NotSupported = 112,

    /// <summary>
    ///     ABI-preserved request result for outbound admission backpressure.
    ///     Awaitable request admission handles this through a WRITABLE token
    ///     before any request completion exists.
    /// </summary>
    Backpressured = 113
}
