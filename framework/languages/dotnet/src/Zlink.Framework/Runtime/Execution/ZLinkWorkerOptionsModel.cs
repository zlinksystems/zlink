namespace Zlink.Framework.Runtime.Execution;

internal sealed class ZLinkWorkerOptionsModel : IZLinkWorkerOptions
{
    private static readonly TimeSpan DefaultIdleTimeout = TimeSpan.FromSeconds(30);

    public int MinThreads { get; set; }

    public int MaxThreads { get; set; } =
        ZLinkProcessExecutionPool.DefaultWorkerPoolMaxThreads(Environment.ProcessorCount);

    public TimeSpan IdleTimeout { get; set; } = DefaultIdleTimeout;

    public ZLinkWorkerPool CreatePool(IZLinkRuntimeFailureReporter errorSink)
    {
        return new ZLinkWorkerPool(MinThreads, MaxThreads, IdleTimeout, errorSink);
    }
}
