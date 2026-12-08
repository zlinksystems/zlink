namespace Zlink.Framework.Runtime.Diagnostics;

internal sealed class ZLinkRuntimeErrorSink : IZLinkRuntimeFailureReporter, IDisposable
{
    private readonly Action<Exception> _processFailure;
    private Action<Exception>? _unhandledCallbackException;
    private int _disposed;

    public ZLinkRuntimeErrorSink(Action<Exception>? processFailure = null)
    {
        _processFailure = processFailure ?? ReportProcessFailure;
    }

    public event Action<Exception> UnhandledCallbackException
    {
        add
        {
            if (Volatile.Read(ref _disposed) == 0)
                _unhandledCallbackException += value;
        }
        remove => _unhandledCallbackException -= value;
    }

    public void ReportHandlerException(Exception exception)
    {
        ReportUnhandledCallbackException(exception);
    }

    public void ReportRuntimeTaskException(string taskName, Exception exception)
    {
        ZLinkFrameworkDebugLog.TaskFailure(taskName, exception);
        NotifyUnhandledCallbackException(exception);
    }

    public void ReportUnhandledCallbackException(Exception exception)
    {
        if (Volatile.Read(ref _disposed) != 0)
            return;
        ZLinkFrameworkDebugLog.UnhandledCallbackFailure(exception);
        NotifyUnhandledCallbackException(exception);
    }

    internal Action<Exception>? CaptureUnhandledCallbackReporter()
    {
        var callback = _unhandledCallbackException;
        return callback is null ? null : exception => Notify(callback, exception);
    }

    /// <summary>
    /// Binds runtime task failure reporting to the current generation's subscribers, so a
    /// report that follows this generation's cleanup still reaches them.
    /// </summary>
    public Action<string, Exception> CaptureRuntimeTaskReporter()
    {
        var callback = _unhandledCallbackException;
        return (taskName, exception) =>
        {
            ZLinkFrameworkDebugLog.TaskFailure(taskName, exception);
            Notify(callback, exception);
        };
    }

    public Action<Exception> CaptureGenerationReporter()
    {
        var callback = _unhandledCallbackException;
        return exception =>
        {
            ZLinkFrameworkDebugLog.UnhandledCallbackFailure(exception);
            try
            {
                _processFailure(exception);
            }
            catch { }
            Notify(callback, exception);
        };
    }

    private static void ReportProcessFailure(Exception exception) =>
        System.Diagnostics.Trace.TraceError(
            "ZLink detached generation cleanup failed: {0}",
            exception
        );

    private void NotifyUnhandledCallbackException(Exception exception)
    {
        if (Volatile.Read(ref _disposed) != 0)
            return;
        Notify(_unhandledCallbackException, exception);
    }

    private static void Notify(Action<Exception>? callback, Exception exception)
    {
        try
        {
            callback?.Invoke(exception);
        }
        catch { }
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);
        _unhandledCallbackException = null;
    }
}
