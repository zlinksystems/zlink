using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData("planFirst")]
    [InlineData("closingFirst")]
    [InlineData("concurrent")]
    public async Task PerActorShellClosing_PlanAndHostClosingResolveSourceLeave(string order)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var services = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateSourceNoticeRuntime(services, TimeProvider.System);
        var failures = new AuditRuntimeFailureReporter();
        runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;
        await using var activation = CreatePerActorClosingActivation(runtime, services);
        var spot = new OneWayLeaveUserSpot(activation);
        activation.AttachSpot(spot);
        var plan = CreateShellClosingPlan(runtime);
        var actor = RegisterProbeActor(
            runtime,
            new ZLinkBackendActorRef(RoutingId.From("source-node"), "source-actor", 1)
        );

        ValueTask PublishAsync() =>
            activation.PublishPerActorShellRelocationPlanAsync(plan, timeout.Token);

        ValueTask CloseAsync() =>
            activation.CloseAsync(
                ZLinkSpotCloseReason.HostShutdown,
                ZLinkSpotClosingDeadline.FromWallTime(plan.ClosingDeadline, TimeProvider.System),
                timeout.Token
            );

        if (order == "concurrent")
        {
            var start = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var publish = RunWhenReadyAsync(PublishAsync);
            var close = RunWhenReadyAsync(CloseAsync);
            start.SetResult();
            await Task.WhenAll(publish, close).WaitAsync(timeout.Token);

            async Task RunWhenReadyAsync(Func<ValueTask> action)
            {
                await start.Task;
                await action();
            }
        }
        else if (order == "planFirst")
        {
            await PublishAsync();
            var delivery = activation.SubmitMigratedActorLeftAsync(actor).AsTask();
            Assert.False(delivery.IsCompleted);
            await CloseAsync();
            await delivery.WaitAsync(timeout.Token);
        }
        else
        {
            await CloseAsync();
            await PublishAsync();
        }

        if (order != "planFirst")
            await activation.SubmitMigratedActorLeftAsync(actor).AsTask().WaitAsync(timeout.Token);
        Assert.Equal(
            ZLinkSpotCloseReason.HostShutdown,
            await spot.ClosingInvoked.Task.WaitAsync(timeout.Token)
        );
        Assert.Equal(0, spot.Probe.Calls);
        var failure = Assert.IsType<ZLinkFrameworkException>(Assert.Single(failures.Failures));
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PerActorShellClosing_DiscardDoesNotClaimDetachedClosing(bool planFirst)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var cleanup = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token);
        await using var services = new ServiceCollection().BuildServiceProvider();
        var runtime = CreateSourceNoticeRuntime(services, TimeProvider.System);
        var failures = new AuditRuntimeFailureReporter();
        runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;
        await using var activation = CreatePerActorClosingActivation(runtime, services);
        var spot = new OneWayLeaveUserSpot(activation);
        activation.AttachSpot(spot);
        var plan = CreateShellClosingPlan(runtime);
        var actor = RegisterProbeActor(
            runtime,
            new ZLinkBackendActorRef(RoutingId.From("source-node"), "source-actor", 1)
        );
        var messageFollow = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var finalizing = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? closing = null;
        if (planFirst)
        {
            await activation.PublishPerActorShellRelocationPlanAsync(plan, timeout.Token);
            closing = BeginDetachedClosing();
        }

        var discard = activation
            .DiscardLocationExecutionAsync(async () =>
            {
                finalizing.SetResult();
                await release.Task;
            })
            .AsTask();
        try
        {
            await finalizing.Task.WaitAsync(timeout.Token);
            if (!planFirst)
                await activation.PublishPerActorShellRelocationPlanAsync(plan, timeout.Token);
            closing ??= BeginDetachedClosing();
            Assert.False(closing.IsCompleted);
            Assert.False(spot.ClosingInvoked.Task.IsCompleted);
            await activation.SubmitMigratedActorLeftAsync(actor).AsTask().WaitAsync(timeout.Token);
            Assert.Equal(0, spot.Probe.Calls);
            var failure = Assert.IsType<ZLinkFrameworkException>(Assert.Single(failures.Failures));
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);

            cleanup.Cancel();
            await closing.WaitAsync(timeout.Token);
            Assert.True(spot.ClosingInvoked.Task.IsCompletedSuccessfully);
            Assert.Equal(ZLinkSpotCloseReason.RelocationOut, await spot.ClosingInvoked.Task);
            Assert.False(discard.IsCompleted);
        }
        finally
        {
            release.TrySetResult();
            await discard.WaitAsync(timeout.Token);
        }

        Task BeginDetachedClosing() =>
            activation
                .InvokePerActorRelocationClosingAfterDrainAsync(messageFollow.Task, cleanup.Token)
                .AsTask();
    }

    private static ZLinkUserSpotActivation CreatePerActorClosingActivation(
        ZLinkFrameworkRuntime runtime,
        IServiceProvider services
    ) =>
        new(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "source-spot",
            RoutingId.From("source-node"),
            "source-node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.PerActor
        );

    private static ZLinkPerActorShellRelocationPlan CreateShellClosingPlan(
        ZLinkFrameworkRuntime runtime
    ) =>
        new(
            RoutingId.From("target-node"),
            2,
            new ZLinkLocationOwnerToken("target-owner", 2),
            3,
            runtime.Registration.TimeProvider.GetUtcNow() + TimeSpan.FromSeconds(5)
        );
}
