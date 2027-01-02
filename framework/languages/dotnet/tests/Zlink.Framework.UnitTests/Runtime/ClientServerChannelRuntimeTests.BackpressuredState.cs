using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests;

public sealed partial class ClientServerChannelRuntimeTests
{
    [Fact]
    public async Task BackpressuredSharedSendAccepted_IsTaskBackedForDoubleAwaitBlockingAndAsTask()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var admitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = client.AwaitBackpressuredSharedSendAcceptedAsync(
            admitted.Task,
            "notice",
            CancellationToken.None,
            draining.Token,
            client.ActiveSendDrainEpochTokenForTest,
            "Channel send"
        );

        admitted.SetResult();

        // Double await on the same ValueTask must succeed (Task-backed).
        await pending;
        await pending;

        // Blocking GetAwaiter().GetResult() on the same ValueTask must succeed.
        pending.GetAwaiter().GetResult();

        // AsTask() followed by re-awaiting must succeed.
        var asTask = pending.AsTask();
        await asTask;
        await asTask;
    }

    [Fact]
    public async Task BackpressuredSharedSendAccepted_MapsDrainAndSubmitFailures()
    {
        using var errors = new ZLinkRuntimeErrorSink();
        using var draining = new CancellationTokenSource();
        await using var backendContext =
            new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        await using var client = new ZLinkClientServerClientRuntime(
            "work",
            backendContext,
            new ZLinkSocketConfig(),
            CancellationToken.None,
            errors,
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None)
        );

        var drainAdmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var epochToken = client.ActiveSendDrainEpochTokenForTest;
        using var cancelAdmitted = epochToken.Register(() => drainAdmitted.TrySetCanceled(epochToken));
        var drainPending = client.AwaitBackpressuredSharedSendAcceptedAsync(
            drainAdmitted.Task,
            "notice",
            CancellationToken.None,
            draining.Token,
            epochToken,
            "Channel send"
        );

        draining.Cancel();
        var drainError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await drainPending
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, drainError.Kind);

        var failedAdmitted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var failedPending = client.AwaitBackpressuredSharedSendAcceptedAsync(
            failedAdmitted.Task,
            "notice",
            CancellationToken.None,
            CancellationToken.None,
            client.ActiveSendDrainEpochTokenForTest,
            "Channel send"
        );
        failedAdmitted.SetException(new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected));
        var submitError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await failedPending
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, submitError.Kind);
    }
}
