using System.Diagnostics.Tracing;
using System.Runtime.CompilerServices;

namespace Zlink.Framework.UnitTests;

internal sealed class MessageFinalizerProbe : EventListener
{
    private static readonly ulong StorageTypeId = unchecked(
        (ulong)
            typeof(Message)
                .Assembly.GetType("Systems.Zlink.Message+NativeStorage", throwOnError: true)!
                .TypeHandle.Value.ToInt64()
    );

    // FinalizeObject reports storage owners across the process. Run callers in
    // IsolatedTestProcess to exclude other tests' thread-local pools.
    private long _finalizers;

    protected override void OnEventSourceCreated(EventSource source)
    {
        if (source.Name == "Microsoft-Windows-DotNETRuntime")
            EnableEvents(source, EventLevel.Verbose, (EventKeywords)1);
    }

    protected override void OnEventWritten(EventWrittenEventArgs data)
    {
        if (
            data.EventName == "FinalizeObject"
            && ulong.TryParse(data.Payload![0]?.ToString(), out var typeId)
            && typeId == StorageTypeId
        )
            Interlocked.Increment(ref _finalizers);
    }

    internal async Task<long> CountAsync(Func<Task> operation)
    {
        await CollectAsync();
        Interlocked.Exchange(ref _finalizers, 0);
        // Keep the operation thread and its storage pool alive through the
        // collection. Its pool is reclaimed separately when the thread exits.
        return await Task.Factory.StartNew(
            () =>
            {
                operation().GetAwaiter().GetResult();
                CollectAsync().GetAwaiter().GetResult();
                return Interlocked.Read(ref _finalizers);
            },
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default
        );
    }

    private static async Task CollectAsync()
    {
        for (var pass = 0; pass < 2; pass++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            // Allow setup frames and exiting-thread TLS pools to become
            // unreachable before the next collection and measurement reset.
            // Runtime finalizer events are also delivered asynchronously.
            await Task.Delay(250);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal static void CreateMessages(bool dispose)
    {
        for (var index = 0; index < 16; index++)
        {
            var message = Message.From("finalizer-detector-control");
            if (dispose)
                message.Dispose();
        }
    }
}
