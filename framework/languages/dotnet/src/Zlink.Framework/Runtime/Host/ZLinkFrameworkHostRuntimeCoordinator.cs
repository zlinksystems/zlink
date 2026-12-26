namespace Zlink.Framework.Runtime.Host;

/// <summary>
/// Owns the start and stop order of Framework runtime resources independently
/// from the host integration that invokes this lifecycle.
/// </summary>
internal sealed class ZLinkFrameworkHostRuntimeCoordinator(
    ZLinkFrameworkRuntime runtime,
    ZLinkRouteMeshRuntimeService routeMeshRuntime,
    ZLinkLocationRuntime? locationRuntime,
    ZLinkAutoConnectLifecycleCoordinator autoConnectLifecycle,
    ZLinkFrameworkMaintenanceRuntime maintenance
)
{
    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        try
        {
            using var startupCancellation = cancellationToken.Register(
                maintenance.RequestStartupCancellation
            );
            if (locationRuntime is not null)
                await locationRuntime
                    .StartAsync(
                        runtime.PrepareLocationNodeRoutingId(),
                        cancellationToken,
                        maintenance.ShutdownCancellationToken
                    )
                    .ConfigureAwait(false);

            await runtime
                .StartAsync(cancellationToken, deferTelemetryRetirement: true)
                .ConfigureAwait(false);
            routeMeshRuntime.Start();
            var state = await runtime
                .EnsureStartedStateAsync(cancellationToken)
                .ConfigureAwait(false);
            // The host enters Serving when its descriptors are published; a
            // host without an owner lease stays Preparing until then (§5).
            await autoConnectLifecycle
                .FrameworkReadyAsync(
                    state,
                    maintenance.MarkServing,
                    cancellationToken,
                    HandleDeferredStartupFailureAsync
                )
                .ConfigureAwait(false);
        }
        catch (Exception startFailure)
        {
            await HandleStartupFailureAsync(startFailure, cancellationToken).ConfigureAwait(false);

            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(startFailure).Throw();
        }
    }

    internal async Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await maintenance
                .ShutdownAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            await maintenance
                .ShutdownAsync(cancellationToken: CancellationToken.None)
                .ConfigureAwait(false);
        }
    }

    private async Task CloseResourcesAsync()
    {
        List<Exception>? failures = null;
        await CaptureAsync(() => autoConnectLifecycle.StopAsync(CancellationToken.None).AsTask())
            .ConfigureAwait(false);
        await CaptureAsync(routeMeshRuntime.StopAsync).ConfigureAwait(false);
        await CaptureAsync(() =>
                runtime.StopAsync(CancellationToken.None, deferTelemetryRetirement: true).AsTask()
            )
            .ConfigureAwait(false);
        await CaptureAsync(() =>
                locationRuntime
                    ?.RemoveOwnedRowsBeforeRoutingIdReleaseAsync(CancellationToken.None)
                    .AsTask()
                ?? Task.CompletedTask
            )
            .ConfigureAwait(false);
        await CaptureAsync(() =>
                locationRuntime?.StopAsync(CancellationToken.None).AsTask() ?? Task.CompletedTask
            )
            .ConfigureAwait(false);

        if (failures is { Count: 1 })
            throw failures[0];
        if (failures is { Count: > 1 })
            throw new AggregateException(failures);
        return;

        async Task CaptureAsync(Func<Task> close)
        {
            try
            {
                await close().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                (failures ??= []).Add(exception);
            }
        }
    }

    private ValueTask HandleDeferredStartupFailureAsync(Exception startFailure) =>
        new(HandleStartupFailureAsync(startFailure, CancellationToken.None));

    private async Task HandleStartupFailureAsync(
        Exception startFailure,
        CancellationToken cancellationToken
    )
    {
        using var lease = runtime.TelemetrySubmission.Current;
        maintenance.MarkError();
        runtime.ClearStreamLinger();
        runtime.ClearMeshLinger();
        try
        {
            if (cancellationToken.IsCancellationRequested)
                await (
                    startFailure is ZLinkOwnerLeaseCancellationCleanupException
                        ? maintenance.ShutdownAfterStartupFailureAsync(
                            maintenance.ShutdownCancellationToken.IsCancellationRequested
                                ? ZLinkDrainForceReason.DeadlineExceeded
                                : ZLinkDrainForceReason.OwnerCleanupFailed
                        )
                        : maintenance.ShutdownAsync()
                ).ConfigureAwait(false);
            else
                await CloseResourcesAsync().ConfigureAwait(false);
        }
        catch (Exception cleanupFailure)
        {
            throw new AggregateException(startFailure, cleanupFailure);
        }
    }
}
