using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class FrameworkRuntimeForceStopDrainTests
{
    [Fact]
    public async Task Accepted_target_attempt_completes_before_force_stop_cancellation()
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        using var errors = new ZLinkRuntimeErrorSink();
        var drainStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var drainCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseAcceptedAttempt = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var acceptedAttemptCompleted = false;
        var acceptedAttemptWasCancelled = false;
        CancellationToken stateToken = default;
        var state = CreateState(
            services,
            errors,
            async _ =>
            {
                drainStarted.TrySetResult();
                acceptedAttemptWasCancelled |= stateToken.IsCancellationRequested;
                await releaseAcceptedAttempt.Task;
                acceptedAttemptWasCancelled |= stateToken.IsCancellationRequested;
                acceptedAttemptCompleted = true;
                drainCompleted.TrySetResult();
            }
        );
        using var deadline = new CancellationTokenSource();
        stateToken = state.ForceStopTokenSource.Token;
        var dispose = state.ForceStopAsync(
            deadline.Token,
            System.Diagnostics.Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(5),
            DateTimeOffset.UtcNow.AddSeconds(5)
        );
        try
        {
            await drainStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(stateToken.IsCancellationRequested);
            Assert.False(drainCompleted.Task.IsCompleted);

            releaseAcceptedAttempt.TrySetResult();
            await drainCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await dispose.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(acceptedAttemptCompleted);
            Assert.False(acceptedAttemptWasCancelled);
        }
        finally
        {
            releaseAcceptedAttempt.TrySetResult();
            if (!dispose.IsCompleted)
            {
                deadline.Cancel();
                await dispose.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            }
        }
    }

    [Fact]
    public async Task Force_stop_deadline_cancels_drain_and_internal_work()
    {
        await using var services = new ServiceCollection().BuildServiceProvider();
        using var errors = new ZLinkRuntimeErrorSink();
        using var deadline = new CancellationTokenSource();
        var drainStarted = new TaskCompletionSource<CancellationToken>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseDrain = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var state = CreateState(
            services,
            errors,
            async drainToken =>
            {
                drainStarted.SetResult(drainToken);
                await releaseDrain.Task;
            }
        );
        var internalToken = state.ForceStopTokenSource.Token;
        var dispose = state.ForceStopAsync(
            deadline.Token,
            System.Diagnostics.Stopwatch.GetElapsedTime(0) + TimeSpan.FromSeconds(5),
            DateTimeOffset.UtcNow.AddSeconds(5)
        );
        try
        {
            var drainToken = await drainStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(drainToken.IsCancellationRequested);
            Assert.False(internalToken.IsCancellationRequested);

            // Trigger the deadline while the drain is held, without a wall-clock race.
            deadline.Cancel();

            Assert.True(drainToken.IsCancellationRequested);
            Assert.True(internalToken.IsCancellationRequested);
            Assert.False(dispose.IsCompleted);
        }
        finally
        {
            releaseDrain.TrySetResult();
            await dispose.AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static ZLinkFrameworkComponentState CreateState(
        IServiceProvider services,
        ZLinkRuntimeErrorSink errors,
        Func<CancellationToken, ValueTask> drain
    )
    {
        var context = DispatchProxy.Create<
            IZLinkBackendRuntimeContext,
            SharedAsyncDisposalTests.BlockingContextProxy
        >();
        ((SharedAsyncDisposalTests.BlockingContextProxy)(object)context).Release.TrySetResult();
        return new ZLinkFrameworkComponentState(
            context,
            new ZLinkFrameworkRegistration(),
            services,
            errors,
            new object(),
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                8,
                1
            ),
            new ZLinkListenerRecords(),
            drain
        );
    }
}
