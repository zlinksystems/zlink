using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Zlink.Framework.Runtime.Diagnostics;

// Host-owned facade; queued records retain the generation lease, never this facade or runtime.
internal sealed class ZLinkTelemetrySubmission : IDisposable
{
    private ZLinkTelemetryLease _current = new();
    internal ZLinkTelemetryLease Current => Volatile.Read(ref _current);

    internal void Renew()
    {
        if (Current.Retired)
            Volatile.Write(ref _current, new ZLinkTelemetryLease());
    }

    internal void LogDiagnostic(
        ILogger? logger,
        LogLevel level,
        Exception? failure,
        string message,
        params object?[] arguments
    ) => LogDiagnostic(logger, level, default, failure, message, arguments);

    internal void LogDiagnostic(
        ILogger? logger,
        LogLevel level,
        EventId eventId,
        Exception? failure,
        string message,
        params object?[] arguments
    ) => LogDiagnostic(logger, level, eventId, failure, message, arguments, null);

    internal void LogDiagnostic(
        ILogger? logger,
        LogLevel level,
        EventId eventId,
        Exception? failure,
        string message,
        object?[] arguments,
        Action<Exception>? reportLoggerFailure
    )
    {
        if (logger is null or NullLogger)
            return;

        ZLinkMessageFlowDelivery.Shared.Submit(
            new ZLinkDiagnosticLogRecord(
                Current,
                logger,
                level,
                eventId,
                failure,
                message,
                arguments,
                Activity.Current?.Context ?? default,
                reportLoggerFailure
            )
        );
    }

    public void Dispose() => Current.Dispose();
}

internal sealed class ZLinkTelemetryLease : IDisposable
{
    internal bool Retired => _retired;
    private volatile bool _retired;

    public void Dispose() => _retired = true;
}

// One process owner. Provider callbacks never execute under the admission lock.
internal sealed class ZLinkMessageFlowDelivery
{
    internal const int Capacity = 8192;

    // Provider discovery must precede capture and event construction without creating the worker.
    internal static bool HasProvider(ILogger logger) =>
        logger is not NullLogger || ZLinkTelemetry.ActivitySource.HasListeners();

    private static readonly Lazy<ZLinkMessageFlowDelivery> ProcessOwner = new(() => new());
    internal static ZLinkMessageFlowDelivery Shared => ProcessOwner.Value;
    internal static bool IsCreated => ProcessOwner.IsValueCreated;

    private readonly object _gate = new();
    private readonly Queue<ZLinkTelemetryRecord> _pending = new(Capacity);
    private readonly long[] _failures = new long[(int)ZLinkTelemetryProviderRole.Fallback + 1];
    private bool _executing;
    private long _overflow;
    private long _reportedOverflow;
    private long _wakeCount;

    private ZLinkMessageFlowDelivery()
    {
        var worker = new Thread(Run) { IsBackground = true, Name = "ZLink message-flow delivery" };
        if (ExecutionContext.IsFlowSuppressed())
            worker.Start();
        else
        {
            using (ExecutionContext.SuppressFlow())
                worker.Start();
        }
    }

    internal (int Pending, bool Executing, long Overflow, long Wakes) State
    {
        get
        {
            lock (_gate)
                return (_pending.Count, _executing, _overflow, _wakeCount);
        }
    }

    internal long FailureCount(ZLinkTelemetryProviderRole role) =>
        Volatile.Read(ref _failures[(int)role]);

    internal static void SubmitStderr(string message) =>
        Shared.Submit(new ZLinkStderrRecord(Console.Error, message));

    internal static void SubmitTraceError(Exception exception) =>
        SubmitTraceError("ZLink detached generation cleanup failed: " + exception);

    internal static void SubmitTraceError(string message) =>
        Shared.Submit(new ZLinkTraceErrorRecord(message));

    internal void Submit(ZLinkTelemetryRecord record)
    {
        lock (_gate)
        {
            if (record.Lease?.Retired == true)
                return;
            if (_pending.Count == Capacity)
            {
                ++_overflow;
                return;
            }
            var wake = _pending.Count == 0 && !_executing;
            _pending.Enqueue(record);
            if (wake)
            {
                ++_wakeCount;
                Monitor.Pulse(_gate);
            }
        }
    }

    private void Run()
    {
        while (true)
        {
            ZLinkTelemetryRecord record;
            lock (_gate)
            {
                _executing = false;
                while (_pending.Count == 0)
                    Monitor.Wait(_gate);
                record = _pending.Dequeue();
                _executing = true;
            }
            Deliver(record);
            long overflow;
            lock (_gate)
            {
                overflow = _overflow - _reportedOverflow;
                _reportedOverflow = _overflow;
            }
            if (overflow != 0)
            {
                try
                {
                    ZLinkRuntimeMetrics.RecordMessageFlowOverflow(overflow);
                }
                catch (Exception error)
                {
                    Failed(ZLinkTelemetryProviderRole.Trace, error);
                }
            }
        }
    }

    private void Deliver(ZLinkTelemetryRecord record)
    {
        try
        {
            if (record is ZLinkDiagnosticLogRecord diagnostic)
            {
                if (diagnostic.Logger.IsEnabled(diagnostic.Level))
                {
                    using var activity = diagnostic.StartLogActivity();
                    diagnostic.Logger.Log(
                        diagnostic.Level,
                        diagnostic.EventId,
                        diagnostic.Failure,
                        diagnostic.Message,
                        diagnostic.Arguments
                    );
                }
            }
            else if (record is ZLinkMessageFlowRecord messageFlow)
                WriteFlowLog(messageFlow);
            else if (record is ZLinkStderrRecord stderr)
                stderr.Writer.WriteLine(stderr.Message);
            else if (record is ZLinkTraceErrorRecord traceError)
                Trace.TraceError("{0}", traceError.Message);
        }
        catch (Exception error)
        {
            if (record is ZLinkStderrRecord)
                Interlocked.Increment(ref _failures[(int)ZLinkTelemetryProviderRole.Stderr]);
            else
                Failed(
                    record is ZLinkTraceErrorRecord
                        ? ZLinkTelemetryProviderRole.Trace
                        : ZLinkTelemetryProviderRole.Logger,
                    error,
                    (record as ZLinkDiagnosticLogRecord)?.ReportLoggerFailure
                );
        }
        if (record is not ZLinkMessageFlowRecord { Source: not null } flow)
            return;
        try
        {
            if (flow.Error is { } failure)
                ZLinkTelemetry.TraceDispatchError(
                    failure,
                    failure.Details,
                    failure.FlowId,
                    failure.FlowOrigin,
                    flow.Source,
                    flow.Parent
                );
            else
                ZLinkTelemetry.TraceMessageFlow(flow.Flow!, flow.Source, flow.Parent);
        }
        catch (Exception error)
        {
            Failed(ZLinkTelemetryProviderRole.Trace, error);
        }
    }

    private static void WriteFlowLog(ZLinkMessageFlowRecord record)
    {
        var level = record.Error is { } error
            ? error.Reason == ZLinkDispatchErrorReason.HandlerException
                ? LogLevel.Error
                : LogLevel.Warning
            : ZLinkTraceFormat.ResolveLogLevel(record.Flow!);
        if (!record.Logger.IsEnabled(level))
            return;
        var fields = record.Error is { } failure
            ? ZLinkTraceFormat.StructuredFields(
                failure,
                failure.Details,
                failure.FlowId,
                failure.FlowOrigin
            )
            : ZLinkTraceFormat.StructuredFields(record.Flow!, record.Flow!.MessageSize);
        record.Logger.Log(
            level,
            default,
            new ZLinkStructuredLogState(fields),
            null,
            static (state, _) => state.ToString()
        );
    }

    private void Failed(
        ZLinkTelemetryProviderRole role,
        Exception error,
        Action<Exception>? reportLoggerFailure = null
    )
    {
        if (
            Interlocked.Increment(ref _failures[(int)role]) != 1
            || FailureCount(ZLinkTelemetryProviderRole.Fallback) != 0
        )
            return;
        try
        {
            reportLoggerFailure?.Invoke(error);
            var message = error
                .Message.Replace("\r\n", "\\n")
                .Replace("\r", "\\n")
                .Replace("\n", "\\n");
            Console.Error.WriteLine(
                "ZLink telemetry {0} provider failed: {1}: {2}",
                role,
                error.GetType().Name,
                message
            );
        }
        catch
        {
            Interlocked.Increment(ref _failures[(int)ZLinkTelemetryProviderRole.Fallback]);
        }
    }
}

internal enum ZLinkTelemetryProviderRole
{
    Logger,
    Trace,
    Stderr,
    Fallback,
}

internal abstract record ZLinkTelemetryRecord(ZLinkTelemetryLease? Lease);

internal sealed record ZLinkStderrRecord(TextWriter Writer, string Message)
    : ZLinkTelemetryRecord(Lease: null);

internal sealed record ZLinkTraceErrorRecord(string Message) : ZLinkTelemetryRecord(Lease: null);

internal sealed record ZLinkMessageFlowRecord(
    ZLinkTelemetryLease Lease,
    ILogger Logger,
    ActivitySource? Source,
    ActivityContext Parent,
    ZLinkMessageFlowEvent? Flow,
    ZLinkDispatchErrorSnapshot? Error
) : ZLinkTelemetryRecord(Lease);

internal sealed record ZLinkDiagnosticLogRecord(
    ZLinkTelemetryLease Lease,
    ILogger Logger,
    LogLevel Level,
    EventId EventId,
    Exception? Failure,
    string Message,
    object?[] Arguments,
    ActivityContext Parent,
    Action<Exception>? ReportLoggerFailure
) : ZLinkTelemetryRecord(Lease)
{
    internal Activity? StartLogActivity()
    {
        if (Parent == default)
            return null;

        var activity = new Activity("ZLink diagnostic log")
            .SetIdFormat(ActivityIdFormat.W3C)
            .SetParentId(Parent.TraceId, Parent.SpanId, Parent.TraceFlags);
        activity.TraceStateString = Parent.TraceState;
        return activity.Start();
    }
}
