using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Framework.Runtime.Protocol;

namespace Zlink.Framework.Runtime.Diagnostics;

internal sealed class ZLinkDispatchErrorReporter(
    ZLinkDispatchOptionsModel options,
    ILogger? logger = null,
    ZLinkFrameworkRuntime? runtime = null,
    ZLinkTelemetrySubmission? submission = null
)
{
    // Success-path tracer companion: every surface already receives a reporter, so
    // exposing the flow tracer here wires all dispatch sites without threading a new
    // parameter. It shares the live options, logger, and host submission facade.
    public ZLinkMessageFlowTracer Flow { get; } =
        new(options, logger, runtime, submission: submission);

    public bool Enabled => Flow.DispatchErrorsEnabled;

    private static readonly object BoundaryKey = new();

    public static T WithBoundary<T>(T error, Pb.FrameworkErrorCode failureCode)
        where T : Exception
    {
        if (failureCode != Pb.FrameworkErrorCode.Unspecified)
            error.Data[BoundaryKey] = failureCode;
        return error;
    }

    public static ZLinkDispatchErrorReason ReasonFrom(
        Exception error,
        Pb.FrameworkErrorCode? failureCode = null
    )
    {
        failureCode ??= error.Data[BoundaryKey] as Pb.FrameworkErrorCode?;
        if (
            failureCode is null
            && error is ZLinkFrameworkException { FrameworkFailureCode: not 0 } frameworkFailure
        )
            failureCode = (Pb.FrameworkErrorCode)
                frameworkFailure.FrameworkFailureCode;
        if (failureCode == Pb.FrameworkErrorCode.PayloadDecodeFailed)
            return ZLinkDispatchErrorReason.PayloadDecodeFailed;
        if (
            failureCode
            is Pb.FrameworkErrorCode.RouteNotConnected
                or Pb.FrameworkErrorCode.ActorLocationStale
                or Pb.FrameworkErrorCode.SpotGenerationStale
                or Pb.FrameworkErrorCode.SpotMoving
        )
            return ZLinkDispatchErrorReason.StaleTarget;
        if (
            (error as ZlinkSubmitException ?? error.InnerException as ZlinkSubmitException) is
            { } submit
        )
        {
            // The transport has projected the binding terminal. Preserve that
            // typed cause instead of attributing it to the application handler.
            switch (submit.Result)
            {
                case ZlinkSubmitException.ErrorCode.NotConnected:
                case ZlinkSubmitException.ErrorCode.NotFound:
                    return ZLinkDispatchErrorReason.StaleTarget;
                case ZlinkSubmitException.ErrorCode.Backpressured:
                    return ZLinkDispatchErrorReason.Backpressure;
            }
        }
        return error is ZLinkFrameworkException framework
            ? framework.Kind switch
            {
                ZLinkFrameworkErrorKind.NotFound => ZLinkDispatchErrorReason.HandlerMissing,
                ZLinkFrameworkErrorKind.ProtocolError => ZLinkDispatchErrorReason.InvalidFrame,
                ZLinkFrameworkErrorKind.ShuttingDown => ZLinkDispatchErrorReason.Shutdown,
                _ => ZLinkDispatchErrorReason.HandlerException,
            }
            : ZLinkDispatchErrorReason.HandlerException;
    }

    public void Report(ZLinkDispatchFailure error)
    {
        Flow.TraceDispatchError(error);
    }

    public void ReportRuntimeTaskException(string taskName, Exception exception) =>
        (
            runtime
            ?? throw new InvalidOperationException("Runtime failure reporting requires a runtime.")
        ).ErrorSink.ReportRuntimeTaskException(taskName, exception);
}
