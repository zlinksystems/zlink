using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using FailureCode = Zlink.Framework.Runtime.Protocol.ServiceWireV1.FrameworkErrorCode;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed class RequestFailureMappingTests
{
    [Fact]
    public void Named_target_one_way_submit_results_agree_for_all_three_callers()
    {
        var cases = new[]
        {
            (
                ZlinkSubmitException.ErrorCode.NotConnected,
                ZLinkOneWaySubmitStatus.RouteNotConnected
            ),
            (ZlinkSubmitException.ErrorCode.NotFound, ZLinkOneWaySubmitStatus.TargetNotFound),
            (ZlinkSubmitException.ErrorCode.Terminated, ZLinkOneWaySubmitStatus.Shutdown),
            (ZlinkSubmitException.ErrorCode.Backpressured, ZLinkOneWaySubmitStatus.Backpressured),
        };
        foreach (var (code, expected) in cases)
        {
            var failure = new ZlinkSubmitException(code);
            foreach (
                var operation in new[]
                {
                    "Direct MeshNode send",
                    "Direct Spot send",
                    "Actor bound-session send",
                }
            )
                Assert.Equal(
                    expected,
                    ZLinkSubmitFailureMapper.ToOneWayResult(failure, operation).Status
                );
        }
    }

    [Fact]
    public void Select_one_changes_only_the_one_way_NotFound_meaning()
    {
        foreach (var code in Enum.GetValues<ZlinkSubmitException.ErrorCode>())
        {
            if (
                code
                is not (
                    ZlinkSubmitException.ErrorCode.NotConnected
                    or ZlinkSubmitException.ErrorCode.NotFound
                    or ZlinkSubmitException.ErrorCode.Terminated
                    or ZlinkSubmitException.ErrorCode.Backpressured
                )
            )
                continue;

            var failure = new ZlinkSubmitException(code);
            var named = ZLinkSubmitFailureMapper.ToOneWayResult(failure, "named target");
            var channel = ZLinkSubmitFailureMapper.ToOneWayResult(
                failure,
                "select-one channel",
                selectOne: true
            );
            Assert.Equal(
                code == ZlinkSubmitException.ErrorCode.NotFound
                    ? ZLinkOneWaySubmitStatus.RouteNotConnected
                    : named.Status,
                channel.Status
            );
        }
    }

    [Fact]
    public void Other_one_way_submit_failures_preserve_the_request_failure_exception()
    {
        foreach (var code in Enum.GetValues<ZlinkSubmitException.ErrorCode>())
        {
            if (
                code
                is ZlinkSubmitException.ErrorCode.Ok
                    or ZlinkSubmitException.ErrorCode.NotConnected
                    or ZlinkSubmitException.ErrorCode.NotFound
                    or ZlinkSubmitException.ErrorCode.Terminated
                    or ZlinkSubmitException.ErrorCode.Backpressured
            )
                continue;

            var failure = new ZlinkSubmitException(code);
            foreach (var selectOne in new[] { false, true })
            {
                var expected = Assert.IsType<ZLinkFrameworkException>(
                    ZLinkRequestFailureMapper.CreateSubmitException(failure, "one-way")
                );
                var actual = Assert.Throws<ZLinkFrameworkException>(() =>
                    ZLinkSubmitFailureMapper.ToOneWayResult(failure, "one-way", selectOne)
                );
                Assert.Equal(expected.Kind, actual.Kind);
                Assert.Equal(expected.RetryAdvice, actual.RetryAdvice);
                Assert.Equal(expected.Message, actual.Message);
                Assert.Same(failure, actual.InnerException);
            }
        }
    }

    [Fact]
    public void Malformed_Envelope_Header_Is_A_Protocol_Error()
    {
        using var header = Message.From("{");

        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(header)
        );
    }

    [Fact]
    public void Undefined_Envelope_Message_Kind_Is_A_Protocol_Error()
    {
        using var encoded = Message.From(
            Convert.FromHexString(
                "08091205726f7574651a064c6f6f6b757022106170706c69636174696f6e2f6a736f6e"
            )
        );

        Assert.Throws<ZLinkEnvelopeProtocolException>(() =>
            ZLinkEnvelopeCodec.DecodeHeader(encoded)
        );
    }

    [Fact]
    public void Spot_Error_Envelope_Preserves_Framework_Error_Kind()
    {
        var parts = ZLinkSpotReplyEnvelope.EncodeErrorParts(
            "spot",
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "spot",
                "Lookup",
                ZLinkEnvelopeCodec.DefaultContentType,
                "correlation",
                null,
                null,
                null,
                null
            ),
            new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Rejected, "draining")
        );
        try
        {
            var reply = ZLinkEnvelopeCodec.DecodeHeader(parts);
            Assert.Equal("rejected", reply.ErrorCode);
            var error = Assert.IsType<ZLinkFrameworkException>(
                ZLinkEnvelopeErrorMapper.CreateException(reply, "fallback")
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Rejected, error.Kind);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    [Fact]
    public void ErrorEnvelope_Preserves_Framework_Error_Kind()
    {
        var request = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Request,
            "route",
            "Lookup",
            ZLinkEnvelopeCodec.DefaultContentType,
            "correlation",
            null,
            null,
            null,
            null
        );
        var reply = ZLinkChannelReplyWriter.CreateErrorHeader(
            "route",
            request,
            new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Rejected, "draining")
        );

        Assert.Equal("rejected", reply.ErrorCode);
        var error = Assert.IsType<ZLinkFrameworkException>(
            ZLinkEnvelopeErrorMapper.CreateException(reply, "fallback")
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Rejected, error.Kind);
        Assert.Equal("draining", error.Message);
    }

    [Fact]
    public void EnvelopeCompletion_Maps_NotConnected_To_RouteNotConnected()
    {
        Exception? observed = null;
        var reply = Array.Empty<Message>();

        ZLinkEnvelopeReplyCompletion.Complete<string>(
            RequestResult.NotConnected,
            reply,
            _ => throw new InvalidOperationException("Completion should not succeed."),
            error => observed = error,
            "test request"
        );

        var error = Assert.IsType<ZLinkFrameworkException>(observed);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.IsType<ZlinkRequestException>(error.InnerException);
    }

    //  06-framework-api "no eligible select-one member": a channel reports
    //  NotFound when eligibility and drain left nothing to pick, while the send
    //  path and its connection are still there. That ends as Unavailable, and a
    //  request and a one-way send agree.
    [Fact]
    public void ChannelCompletion_Maps_Native_NotFound_To_Unavailable()
    {
        var error = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateChannelCompletionException(
                RequestResult.NotFound,
                "channel request"
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.IsType<ZlinkRequestException>(error.InnerException);
    }

    [Fact]
    public void ChannelSubmit_Maps_Native_NotFound_To_Unavailable()
    {
        var error = ZLinkSubmitFailureMapper.CreateChannelException(
            SubmitResult.NotFound,
            "channel 'game.api'"
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.Equal(ZLinkRetryAdvice.RetryAfterBackoff, error.RetryAdvice);
    }

    [Fact]
    public void ChannelSubmit_Maps_Native_NotConnected_To_Unavailable_Route()
    {
        var error = ZLinkSubmitFailureMapper.CreateChannelException(
            SubmitResult.NotConnected,
            "channel 'game.api'"
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.Equal(ZLinkRetryAdvice.RetryAfterBackoff, error.RetryAdvice);
    }

    [Fact]
    public void Completion_Backpressure_Maps_To_DeadlineExceeded()
    {
        var error = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(
                RequestResult.Backpressured,
                "completion"
            )
        );

        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
        Assert.Equal(ZLinkRetryAdvice.DoNotRetry, error.RetryAdvice);
    }

    [Fact]
    public void RawCompletion_Maps_NotFound_To_RequestTargetNotFound()
    {
        Exception? observed = null;
        var reply = Array.Empty<Message>();

        ZLinkRawReplyCompletion.Complete(
            RequestResult.NotFound,
            reply,
            _ => throw new InvalidOperationException("Completion should not succeed."),
            error => observed = error,
            "raw request"
        );

        var error = Assert.IsType<ZLinkFrameworkException>(observed);
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
        Assert.IsType<ZlinkRequestException>(error.InnerException);
    }

    [Fact]
    public void RawCompletion_Maps_TimedOut_To_DeadlineExceeded()
    {
        Exception? observed = null;
        var reply = Array.Empty<Message>();

        ZLinkRawReplyCompletion.Complete(
            RequestResult.TimedOut,
            reply,
            _ => throw new InvalidOperationException("Completion should not succeed."),
            error => observed = error,
            "raw request"
        );

        var error = Assert.IsType<ZLinkFrameworkException>(observed);
        Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, error.Kind);
    }

    [Theory]
    [InlineData(RequestResult.Terminated, ZLinkFrameworkErrorKind.ShuttingDown)]
    [InlineData(RequestResult.NotFound, ZLinkFrameworkErrorKind.NotFound)]
    [InlineData(RequestResult.TimedOut, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData(RequestResult.ProtocolError, ZLinkFrameworkErrorKind.ProtocolError)]
    [InlineData(RequestResult.Rejected, ZLinkFrameworkErrorKind.Rejected)]
    [InlineData(RequestResult.NotConnected, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(RequestResult.Backpressured, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData(RequestResult.InvalidArgument, ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData(RequestResult.InvalidState, ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData(RequestResult.NotSupported, ZLinkFrameworkErrorKind.InternalFailure)]
    [InlineData(RequestResult.InternalError, ZLinkFrameworkErrorKind.InternalFailure)]
    [InlineData(RequestResult.Conflict, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(RequestResult.Busy, ZLinkFrameworkErrorKind.Unavailable)]
    public void Completion_Maps_Native_Result_To_Framework_Error(
        RequestResult result,
        ZLinkFrameworkErrorKind expected
    )
    {
        var error = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(result, "request")
        );

        Assert.Equal(expected, error.Kind);
    }

    //  Ownership-aware remote-reply classification: a fine failure code refines
    //  the coarse terminal (spec 32-framework-error-model:81-118). These rows are
    //  the discriminators that encode the ownership ruling — a source-owned bound
    //  would classify differently, but every caller of this overload is a remote
    //  reply header.
    // Failure numbers come from FrameworkErrorCode in service-wire-v1.proto (v2 records).
    [Theory]
    //  actorAlreadyExists -> AlreadyExists (fine code wins over the terminal).
    [InlineData(RequestResult.Busy, 4, ZLinkFrameworkErrorKind.AlreadyExists)]
    [InlineData(RequestResult.Busy, 5, ZLinkFrameworkErrorKind.TypeMismatch)]
    [InlineData(RequestResult.Busy, 8, ZLinkFrameworkErrorKind.TypeMismatch)]
    //  actorSessionNotBound -> InvalidOperation (the row the private table omitted).
    [InlineData(RequestResult.Busy, 9, ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData(RequestResult.NotFound, 10, ZLinkFrameworkErrorKind.NotFound)]
    [InlineData(RequestResult.Busy, 14, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(RequestResult.Busy, 17, ZLinkFrameworkErrorKind.ProtocolError)]
    //  workerQueueFull on a remote reply is the target's queue -> Unavailable,
    //  never a Framework queue-capacity failure.
    [InlineData(RequestResult.Busy, 19, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(RequestResult.Busy, 20, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    //  actorLocationStale is a remote ownership race and therefore public
    //  Unavailable, including a superseded canonical Actor-join PREPARE.
    [InlineData(RequestResult.Conflict, 22, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(RequestResult.Busy, 34, ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData(RequestResult.Busy, 36, ZLinkFrameworkErrorKind.DataLost)]
    public void Completion_FineFailureCode_Refines_Terminal(
        RequestResult result,
        int failureErrno,
        ZLinkFrameworkErrorKind expected
    )
    {
        var error = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(result, failureErrno, "request")
        );

        Assert.Equal(expected, error.Kind);
        Assert.IsType<ZlinkRequestException>(error.InnerException);
    }

    [Theory]
    [InlineData(RequestResult.Backpressured, 0, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    //  None(0): a remote Conflict/Busy with no fine code stays the coarse
    //  Unavailable (remote owner/queue state).
    [InlineData(RequestResult.Conflict, 0, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(RequestResult.Busy, 0, ZLinkFrameworkErrorKind.Unavailable)]
    //  An unrecognised fine code falls through to the coarse terminal.
    [InlineData(RequestResult.Backpressured, 9999, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    public void Completion_FineFailureCode_FallsThrough_To_Coarse_Terminal(
        RequestResult result,
        int failureErrno,
        ZLinkFrameworkErrorKind expected
    )
    {
        var error = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(result, failureErrno, "request")
        );

        Assert.Equal(expected, error.Kind);
    }

    [Theory]
    [InlineData(SubmitResult.NotAdmitted, ZLinkFrameworkErrorKind.Rejected)]
    [InlineData(SubmitResult.Terminated, ZLinkFrameworkErrorKind.ShuttingDown)]
    [InlineData(SubmitResult.NotFound, ZLinkFrameworkErrorKind.NotFound)]
    [InlineData(SubmitResult.InvalidArgument, ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData(SubmitResult.InvalidHandle, ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData(SubmitResult.InvalidState, ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData(SubmitResult.ThreadViolation, ZLinkFrameworkErrorKind.InvalidOperation)]
    [InlineData(SubmitResult.Backpressured, ZLinkFrameworkErrorKind.Unavailable)]
    public void Submit_Maps_Native_Result_To_Framework_Error(
        SubmitResult result,
        ZLinkFrameworkErrorKind expected
    )
    {
        var error = ZLinkSubmitFailureMapper.CreateException(result, "request");

        Assert.Equal(expected, error.Kind);
        var fromException = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateSubmitException(
                new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result),
                "request",
                completionFailure: false
            )
        );
        Assert.Equal(error.Kind, fromException.Kind);
        if (result == SubmitResult.Backpressured)
        {
            var completed = Assert.IsType<ZLinkFrameworkException>(
                ZLinkRequestFailureMapper.CreateSubmitException(
                    new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Backpressured),
                    "WRITABLE completion"
                )
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, completed.Kind);
        }
    }

    [Theory]
    [InlineData(ZlinkSubmitException.ErrorCode.NotAdmitted, ZLinkFrameworkErrorKind.Rejected)]
    [InlineData(
        ZlinkSubmitException.ErrorCode.InvalidState,
        ZLinkFrameworkErrorKind.InvalidOperation
    )]
    [InlineData(
        ZlinkSubmitException.ErrorCode.InvalidArgument,
        ZLinkFrameworkErrorKind.InvalidOperation
    )]
    [InlineData(
        ZlinkSubmitException.ErrorCode.InvalidHandle,
        ZLinkFrameworkErrorKind.InvalidOperation
    )]
    [InlineData(
        ZlinkSubmitException.ErrorCode.ThreadViolation,
        ZLinkFrameworkErrorKind.InvalidOperation
    )]
    [InlineData(
        ZlinkSubmitException.ErrorCode.NotSupported,
        ZLinkFrameworkErrorKind.InternalFailure
    )]
    [InlineData(
        ZlinkSubmitException.ErrorCode.InternalError,
        ZLinkFrameworkErrorKind.InternalFailure
    )]
    public void SubmitException_Maps_Native_ErrorCode_To_Framework_Error(
        ZlinkSubmitException.ErrorCode code,
        ZLinkFrameworkErrorKind expected
    )
    {
        var error = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateSubmitException(
                new ZlinkSubmitException(code),
                "request"
            )
        );

        Assert.Equal(expected, error.Kind);
    }

    [Theory]
    [InlineData(true, SubmitResult.NotConnected)]
    [InlineData(false, SubmitResult.Terminated)]
    public void Native_Terminated_Submit_Is_Unavailable_Only_While_Source_Is_Serving(
        bool sourceAcceptsApplicationOperations,
        SubmitResult expected
    )
    {
        var result = ZLinkManagedMeshNode.NormalizeNativeSubmitFailure(
            ZlinkSubmitException.ErrorCode.Terminated,
            sourceAcceptsApplicationOperations
        );

        Assert.Equal(expected, result);
    }

    [Theory]
    [InlineData(true, RequestResult.NotConnected)]
    [InlineData(false, RequestResult.Terminated)]
    public void Native_Terminated_Request_Is_Unavailable_Only_While_Source_Is_Serving(
        bool sourceAcceptsApplicationOperations,
        RequestResult expected
    )
    {
        var result = ZLinkManagedMeshNode.NormalizeNativeRequestFailure(
            ZlinkRequestException.ErrorCode.Terminated,
            sourceAcceptsApplicationOperations
        );

        Assert.Equal(expected, result);
    }

    [Fact]
    public async Task SpotRouteNativeReply_CancellationDisposesLateOkReply()
    {
        using var cancellation = new CancellationTokenSource();
        using var completion = new ZLinkNativeReplyCompletion<RequestResult>(cancellation.Token);

        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => completion.Task);

        using var lateReply = Message.From("late-route-cancellation-reply");
        completion.Complete(RequestResult.Ok, [lateReply]);

        Assert.True(MessageTestAssertions.IsDisposed(lateReply));
    }

    [Fact]
    public async Task SpotRouteNativeReply_TimeoutDisposesLateOkReply()
    {
        using var completion = new ZLinkNativeReplyCompletion<RequestResult>(
            CancellationToken.None
        );

        completion.Fail(new TimeoutException("route request timed out"), []);
        await Assert.ThrowsAsync<TimeoutException>(() => completion.Task);

        using var lateReply = Message.From("late-route-timeout-reply");
        completion.Complete(RequestResult.Ok, [lateReply]);

        Assert.True(MessageTestAssertions.IsDisposed(lateReply));
    }

    //  Spec 32-framework-error-model:91-92 — an Ok lifecycle record whose reply
    //  lacks the operation-specific completion cannot be processed:
    //  ProtocolError, never InternalFailure via the coarse terminal map.
    //  Non-OK records keep the ownership-aware terminal/fine classification
    //  (codex round-11 findings 3 and 6).
    // Failure numbers come from FrameworkErrorCode in service-wire-v1.proto (v2 records).
    [Theory]
    [InlineData((int)RequestResult.Ok, 0, ZLinkFrameworkErrorKind.ProtocolError)]
    [InlineData((int)RequestResult.Ok, 19, ZLinkFrameworkErrorKind.ProtocolError)]
    [InlineData((int)RequestResult.Busy, 0, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData((int)RequestResult.TimedOut, 0, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData((int)RequestResult.Terminated, 0, ZLinkFrameworkErrorKind.ShuttingDown)]
    [InlineData((int)RequestResult.Backpressured, 0, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    [InlineData((int)RequestResult.Conflict, 19, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData((int)RequestResult.Conflict, 20, ZLinkFrameworkErrorKind.DeadlineExceeded)]
    public void Lifecycle_Failure_Classifies_Ok_Missing_Completion_As_Protocol_Error(
        int terminalResult,
        int failureErrno,
        ZLinkFrameworkErrorKind expected
    )
    {
        Assert.Equal(
            expected,
            ZLinkBackendSpotNodeWrapper.MapLifecycleFailure(terminalResult, failureErrno)
        );
    }

    [Fact]
    public async Task SpotRouteNativeReply_NormalWinnerTransfersOwnershipAndDisposesDuplicateReply()
    {
        using var completion = new ZLinkNativeReplyCompletion<RequestResult>(
            CancellationToken.None
        );
        using var winner = Message.From("route-winner");
        using var duplicate = Message.From("route-duplicate");

        completion.Complete(RequestResult.Ok, [winner]);
        var result = await completion.Task;
        completion.Complete(RequestResult.Ok, [duplicate]);

        Assert.Equal(RequestResult.Ok, result.Result);
        Assert.Same(winner, Assert.Single(result.Reply));
        Assert.Equal("route-winner", winner.GetString());
        Assert.True(MessageTestAssertions.IsDisposed(duplicate));
    }

    //  Pins the generated schema terminal-failure-integrity predicate
    //  (service-wire-v1.schema.json; spec 51-internal-service-wire-protocol:
    //  43-47): success is ok+none, boundary terminals carry none, typed
    //  failures must match their exact schema terminal, unknown or reserved
    //  failure codes are invalid. NOTE: the predicate is not yet wired into
    //  TryDecodeReply — live .NET producers still emit the schema-illegal
    //  TimedOut(101)+WorkerTimedOut(19) pair (see the 101+19 row below), which
    //  must be fixed across languages before decode-side enforcement lands.
    [Theory]
    [InlineData((int)Pb.RequestTerminalResult.Ok, null, true)]
    [InlineData((int)Pb.RequestTerminalResult.NotFound, (int)FailureCode.HandlerNotFound, true)]
    [InlineData((int)Pb.RequestTerminalResult.InternalError, (int)FailureCode.RequestFailed, true)]
    [InlineData((int)Pb.RequestTerminalResult.InternalError, (int)FailureCode.WorkerTimedOut, true)]
    [InlineData((int)Pb.RequestTerminalResult.Rejected, (int)FailureCode.WorkerQueueFull, true)]
    [InlineData(
        (int)Pb.RequestTerminalResult.ProtocolError,
        (int)FailureCode.RequestProtocolError,
        true
    )]
    [InlineData((int)Pb.RequestTerminalResult.Conflict, (int)FailureCode.SpotGenerationStale, true)]
    [InlineData((int)Pb.RequestTerminalResult.Busy, null, true)]
    [InlineData((int)Pb.RequestTerminalResult.Backpressured, null, true)]
    [InlineData(
        (int)Pb.RequestTerminalResult.ProtocolError,
        (int)FailureCode.ActorAlreadyExists,
        false
    )]
    [InlineData((int)Pb.RequestTerminalResult.NotFound, (int)FailureCode.WorkerQueueFull, false)]
    [InlineData((int)Pb.RequestTerminalResult.Busy, (int)FailureCode.SpotCreateFailed, false)]
    [InlineData((int)Pb.RequestTerminalResult.Ok, (int)FailureCode.HandlerNotFound, false)]
    [InlineData((int)Pb.RequestTerminalResult.TimedOut, (int)FailureCode.WorkerTimedOut, false)]
    [InlineData((int)Pb.RequestTerminalResult.InternalError, 24, false)]
    [InlineData((int)Pb.RequestTerminalResult.InternalError, 27, false)]
    [InlineData((int)Pb.RequestTerminalResult.InternalError, 100, false)]
    public void Schema_Terminal_Failure_Integrity_Predicate_Matches_The_Schema(
        int terminal,
        int? failureCode,
        bool valid
    )
    {
        Assert.Equal(
            valid,
            RequestWireFailureTableTests.ValidateCompletion(
                (Pb.RequestTerminalResult)terminal,
                (FailureCode?)failureCode
            )
                is null
        );
    }

    [Fact]
    public void Canonical_Terminal_Completion_Enforces_The_Schema_Pairing()
    {
        var payload = new Pb.PayloadDescriptor { PacketName = "packet", ContentType = "content" };

        Assert.Null(
            RequestWireFailureTableTests.ValidateCompletion(
                Pb.RequestTerminalResult.Ok,
                null,
                payload
            )
        );
        Assert.Null(
            RequestWireFailureTableTests.ValidateCompletion(
                Pb.RequestTerminalResult.InternalError,
                FailureCode.WorkerTimedOut
            )
        );
        Assert.Equal(
            "failureCode",
            RequestWireFailureTableTests
                .ValidateCompletion(Pb.RequestTerminalResult.TimedOut, FailureCode.WorkerTimedOut)
                ?.Field
        );
        Assert.Equal(
            "payloadDescriptor",
            RequestWireFailureTableTests
                .ValidateCompletion(
                    Pb.RequestTerminalResult.InternalError,
                    FailureCode.WorkerTimedOut,
                    payload
                )
                ?.Field
        );
    }
}

public sealed class RequestWireFailureTableTests
{
    internal static ValidationError? ValidateCompletion(
        Pb.RequestTerminalResult terminal,
        FailureCode? failureCode,
        Pb.PayloadDescriptor? payload = null
    )
    {
        var completion = new Pb.FrozenRecordBody.Types.Case11
        {
            TerminalResult = terminal,
            PayloadDescriptor = payload,
        };
        if (failureCode is { } code)
            completion.FailureCode = code;
        return ServiceWireValidator.Validate(completion);
    }

    [Fact]
    public void Every_mapping_row_obeys_schema_terminal_failure_integrity()
    {
        foreach (var mapping in ZLinkRequestFailureMapper.Mappings)
            Assert.True(
                ValidateCompletion(
                    ZLinkServiceWireCodec.ToWireRequestResult(mapping.Result),
                    mapping.Code == FailureCode.Unspecified ? null : mapping.Code
                )
                    is null,
                $"{mapping.Kind}: {mapping.Result}/{mapping.Code}"
            );
        Assert.NotNull(
            ValidateCompletion(Pb.RequestTerminalResult.Conflict, FailureCode.ActorCreateRejected)
        );
    }

    [Theory]
    [InlineData(
        ZLinkFrameworkErrorKind.NotFound,
        RequestResult.NotFound,
        (int)FailureCode.RequestTargetNotFound
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.AlreadyExists,
        RequestResult.Conflict,
        (int)FailureCode.ActorAlreadyExists
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.TypeMismatch,
        RequestResult.Conflict,
        (int)FailureCode.SpotTypeMismatch
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.Rejected,
        RequestResult.Rejected,
        (int)FailureCode.RequestRejected
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.Unavailable,
        RequestResult.InternalError,
        (int)FailureCode.RouteNotConnected
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.DeadlineExceeded,
        RequestResult.InternalError,
        (int)FailureCode.WorkerTimedOut
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.ShuttingDown,
        RequestResult.Terminated,
        (int)FailureCode.Unspecified
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.ProtocolError,
        RequestResult.ProtocolError,
        (int)FailureCode.RequestProtocolError
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.InvalidOperation,
        RequestResult.InvalidState,
        (int)FailureCode.Unspecified
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.DataLost,
        RequestResult.InternalError,
        (int)FailureCode.RelocationDataLost
    )]
    [InlineData(
        ZLinkFrameworkErrorKind.InternalFailure,
        RequestResult.InternalError,
        (int)FailureCode.RequestFailed
    )]
    public void General_representatives_round_trip_with_coarse_terminal(
        ZLinkFrameworkErrorKind kind,
        RequestResult result,
        int code
    )
    {
        var reply = ZLinkRequestFailureMapper.TargetFailureReply(
            new ZLinkFrameworkException(kind, "target")
        );
        Assert.Equal((result, (FailureCode)code), reply);
        var received = Assert.IsType<ZLinkFrameworkException>(
            ZLinkRequestFailureMapper.CreateCompletionException(result, (int)code, "source")
        );
        Assert.Equal(kind, received.Kind);
    }

    [Fact]
    public void Existing_fallbacks_and_relocation_receive_kind_are_preserved()
    {
        Assert.Equal(
            (RequestResult.InternalError, FailureCode.RequestFailed),
            ZLinkRequestFailureMapper.TargetFailureReply(
                new ZLinkFrameworkException(ZLinkFrameworkErrorKind.NotConfigured, "target")
            )
        );
        Assert.Equal(
            (RequestResult.InternalError, FailureCode.RequestFailed),
            ZLinkRequestFailureMapper.TargetFailureReply(new Exception("target"))
        );
        Assert.Null(ZLinkRequestFailureMapper.ClassifyFineFailure(0));
        Assert.Null(ZLinkRequestFailureMapper.ClassifyFineFailure(int.MaxValue));
        Assert.Equal(
            ZLinkFrameworkErrorKind.InvalidOperation,
            ZLinkRequestFailureMapper.RelocationFailureKind(FailureCode.SpotGenerationStale)
        );
        Assert.Equal(
            FailureCode.RelocationDataLost,
            ZLinkRequestFailureMapper.TargetFailureCode(
                new Zlink.Framework.Runtime.Locations.ZLinkRelocationDataLostException("lost")
            )
        );
    }

    [Fact]
    public void Error_model_fixture_matches_receive_and_send()
    {
        var root = new System.IO.DirectoryInfo(AppContext.BaseDirectory);
        const string relative = "framework/runtime/conformance/framework-error-mapping-v1.json";
        while (
            root is not null
            && !System.IO.File.Exists(System.IO.Path.Combine(root.FullName, relative))
        )
            root = root.Parent;
        using var fixture = System.Text.Json.JsonDocument.Parse(
            System.IO.File.ReadAllText(System.IO.Path.Combine(root!.FullName, relative))
        );
        Assert.Equal(25, fixture.RootElement.GetProperty("receive").GetArrayLength());
        // The fixture uses legacy IDs. The values below pin FrameworkErrorCode
        // numbers for v2 records in service-wire-v1.proto.
        Dictionary<int, int> wireCodes = new()
        {
            [0] = 0, // unspecified
            [1] = 2, // actorRouteNotFound
            [2] = 3, // actorCreateFailed
            [3] = 4, // actorAlreadyExists
            [4] = 5, // actorTypeMismatch
            [5] = 6, // spotCreateFailed
            [6] = 7, // spotRouteNotFound
            [7] = 8, // spotTypeMismatch
            [8] = 9, // actorSessionNotBound
            [9] = 10, // handlerNotFound
            [10] = 11, // routeHandlerNotFound
            [11] = 12, // actorDispatchHandlerNotFound
            [12] = 13, // payloadDecodeFailed
            [13] = 14, // routeNotConnected
            [14] = 15, // requestTargetNotFound
            [15] = 16, // requestRejected
            [16] = 17, // requestProtocolError
            [17] = 18, // requestFailed
            [18] = 19, // workerQueueFull
            [19] = 20, // workerTimedOut
            [20] = 21, // workerFailed
            [21] = 22, // actorLocationStale
            [22] = 23, // actorCreateRejected
            [33] = 34, // spotGenerationStale
            [34] = 35, // spotMoving
            [35] = 36, // relocationDataLost
        };
        foreach (var row in fixture.RootElement.GetProperty("receive").EnumerateArray())
        {
            var kind = Enum.Parse<ZLinkFrameworkErrorKind>(row.GetProperty("kind").GetString()!);
            var code = wireCodes[row.GetProperty("failureCode").GetInt32()];
            var terminal = (RequestResult)row.GetProperty("terminalResult").GetInt32();
            Assert.Equal(kind, ZLinkRequestFailureMapper.ClassifyFineFailure(code));
            Assert.Equal(kind, ZLinkRequestFailureMapper.RelocationFailureKind((FailureCode)code));
            var incoming = Assert.IsType<ZLinkFrameworkException>(
                ZLinkRequestFailureMapper.CreateCompletionException(terminal, code, "fixture")
            );
            var (receivedTerminal, receivedCode) = ZLinkRequestFailureMapper.TargetFailureReply(
                incoming
            );
            Assert.Equal((terminal, code), (receivedTerminal, (int)receivedCode));
            Assert.Equal(code, (int)ZLinkRequestFailureMapper.TargetFailureCode(incoming));
            foreach (var target in fixture.RootElement.GetProperty("send").EnumerateArray())
            {
                var targetKind = Enum.Parse<ZLinkFrameworkErrorKind>(
                    target.GetProperty("kind").GetString()!
                );
                var expected =
                    targetKind == kind
                        ? (terminal, code)
                        : (
                            (RequestResult)target.GetProperty("terminalResult").GetInt32(),
                            wireCodes[target.GetProperty("failureCode").GetInt32()]
                        );
                var (forwardedTerminal, forwardedCode) =
                    ZLinkRequestFailureMapper.TargetFailureReply(
                        new ZLinkFrameworkException(targetKind, "forward", innerException: incoming)
                    );
                Assert.Equal(expected, (forwardedTerminal, (int)forwardedCode));
            }
        }
        Assert.Equal(12, fixture.RootElement.GetProperty("send").GetArrayLength());
        foreach (var row in fixture.RootElement.GetProperty("send").EnumerateArray())
        {
            var error = new ZLinkFrameworkException(
                Enum.Parse<ZLinkFrameworkErrorKind>(row.GetProperty("kind").GetString()!),
                "fixture"
            );
            Assert.Equal(
                wireCodes[
                    row.TryGetProperty("codeOnlyFailureCode", out var codeOnly)
                        ? codeOnly.GetInt32()
                        : row.GetProperty("failureCode").GetInt32()
                ],
                (int)ZLinkRequestFailureMapper.TargetFailureCode(error)
            );
            var (sentTerminal, sentCode) = ZLinkRequestFailureMapper.TargetFailureReply(error);
            Assert.Equal(
                (
                    (RequestResult)row.GetProperty("terminalResult").GetInt32(),
                    wireCodes[row.GetProperty("failureCode").GetInt32()]
                ),
                (sentTerminal, (int)sentCode)
            );
        }
    }
}
