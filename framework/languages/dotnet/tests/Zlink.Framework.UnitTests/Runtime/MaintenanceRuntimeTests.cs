using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

public sealed class MaintenanceRuntimeTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FrameworkDiagnosticLogTests_Maintenance_completes_while_the_provider_is_blocked(
        bool relocate
    )
    {
        var logger = new BlockingDiagnosticLogger<ZLinkFrameworkMaintenanceRuntime>(
            relocate
                ? "zlink.runtime.host.relocation_changed"
                : "zlink.runtime.host.termination_changed"
        );
        using var fixture = Create(logger: logger);
        fixture.Runtime.MarkServing();
        fixture.Executor.Complete.SetResult(null);
        var operation = Task.Run(async () =>
        {
            if (relocate)
                Assert.Equal(
                    ZLinkFrameworkRelocationOutcome.Relocated,
                    (
                        await fixture.Runtime.RelocateAsync(
                            new ZLinkFrameworkRelocationOptions
                            {
                                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                            }
                        )
                    ).Outcome
                );
            else
                Assert.Equal(
                    ZLinkFrameworkTerminationOutcome.Stopped,
                    (await fixture.Runtime.ShutdownAsync()).Outcome
                );
        });
        var log = await logger.AssertDeliveredWhileCompletingAsync(operation);
        Assert.Equal(Microsoft.Extensions.Logging.LogLevel.Information, log.Level);
    }

    [Fact]
    public void Status_Reuses_Last_Publication_When_Public_Fields_Are_Unchanged()
    {
        using var fixture = Create();

        var initial = fixture.Runtime.Status;

        Assert.Equal(1UL, initial.Sequence);
        Assert.Same(initial, fixture.Runtime.Status);
        fixture.Runtime.MarkServing();
        var serving = fixture.Runtime.Status;
        Assert.Equal(initial.Sequence + 1, serving.Sequence);
        Assert.Same(serving, fixture.Runtime.Status);
    }

    [Fact]
    public async Task Observe_Uses_The_Same_Publication_As_Status()
    {
        using var fixture = Create();
        fixture.Runtime.MarkServing();
        var initial = fixture.Runtime.Status;
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observer = fixture
            .Runtime.ObserveAsync(cancellation.Token)
            .GetAsyncEnumerator();

        Assert.True(await observer.MoveNextAsync());
        Assert.Same(initial, observer.Current.Status);
        Assert.Same(observer.Current.Status, fixture.Runtime.Status);

        fixture.Runtime.MarkError();
        Assert.True(await observer.MoveNextAsync());
        Assert.Equal(initial.Sequence + 1, observer.Current.Status.Sequence);
        Assert.Same(observer.Current.Status, fixture.Runtime.Status);
    }

    [Fact]
    public void Publication_Does_Not_Advance_Sequence_For_Unchanged_Public_Fields()
    {
        using var fixture = Create();
        fixture.Runtime.MarkError();
        var first = fixture.Runtime.Status;

        fixture.Runtime.MarkError();

        Assert.Equal(first.Sequence, fixture.Runtime.Status.Sequence);
        Assert.Equal(first.ObservedAt, fixture.Runtime.Status.ObservedAt);
        Assert.Same(first, fixture.Runtime.Status);
    }

    [Fact]
    public void LifecycleRuntimeTypes_AreOwnedBy_FrameworkCoreAssembly()
    {
        var coreAssembly = typeof(ZLinkFrameworkRuntime).Assembly;

        Assert.Equal("Zlink.Framework", coreAssembly.GetName().Name);
        Assert.Same(coreAssembly, typeof(ZLinkFrameworkMaintenanceRuntime).Assembly);
        Assert.Same(coreAssembly, typeof(ZLinkDrainCoordinator).Assembly);
        Assert.Same(coreAssembly, typeof(ZLinkFrameworkDrainExecutor).Assembly);
        Assert.Null(
            Type.GetType(
                "Zlink.Framework.AspNetCore.ZLinkFrameworkMaintenanceRuntime, Zlink.Framework.AspNetCore"
            )
        );
        Assert.Null(
            Type.GetType(
                "Zlink.Framework.AspNetCore.ZLinkDrainCoordinator, Zlink.Framework.AspNetCore"
            )
        );
        Assert.Null(
            Type.GetType(
                "Zlink.Framework.AspNetCore.ZLinkFrameworkDrainExecutor, Zlink.Framework.AspNetCore"
            )
        );
    }

    [Fact]
    public void ShutdownTracking_SafeToShutdown_FalseWhilePendingUnitsRemain()
    {
        var tracking = new ZLinkRelocationShutdownTracking();
        var changes = 0;
        tracking.Changed += () => changes++;

        Assert.True(tracking.SafeToShutdown);

        var first = tracking.Begin();
        Assert.False(tracking.SafeToShutdown);
        Assert.Equal(1, changes);

        var second = tracking.Begin();
        Assert.False(tracking.SafeToShutdown);
        //  A second concurrent unit does not flip SafeToShutdown again —
        //  it was already false.
        Assert.Equal(1, changes);

        first.Dispose();
        Assert.False(tracking.SafeToShutdown);
        Assert.Equal(1, changes);

        second.Dispose();
        Assert.True(tracking.SafeToShutdown);
        Assert.Equal(2, changes);

        //  Idempotent: disposing again must not double-release or re-fire.
        second.Dispose();
        Assert.True(tracking.SafeToShutdown);
        Assert.Equal(2, changes);
    }

    [Fact]
    public void Status_SafeToShutdown_DefaultsTrue_WhenNoSnapshotProvided()
    {
        using var fixture = Create();

        Assert.True(fixture.Runtime.Status.SafeToShutdown);
    }

    [Fact]
    public void Status_SafeToShutdown_ReflectsInjectedSnapshot()
    {
        var executor = new MaintenanceExecutor();
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var safeToShutdown = false;
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException(),
            safeToShutdownSnapshot: () => safeToShutdown
        );

        var initial = runtime.Status;
        Assert.False(initial.SafeToShutdown);

        safeToShutdown = true;
        var changed = runtime.Status;
        Assert.True(changed.SafeToShutdown);
        Assert.Equal(initial.Sequence + 1, changed.Sequence);
        Assert.Same(changed, runtime.Status);
    }

    [Fact]
    public async Task Status_SafeToShutdown_Change_RepublishesToObservers()
    {
        var executor = new MaintenanceExecutor();
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var safeToShutdown = false;
        Action? changeHandler = null;
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException(),
            safeToShutdownSnapshot: () => safeToShutdown,
            subscribeSafeToShutdownChanged: handler => changeHandler = handler
        );

        Assert.NotNull(changeHandler);
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var observed = runtime
            .ObserveAsync(cancellation.Token)
            .GetAsyncEnumerator(cancellation.Token);
        var initial = await observed.MoveNextAsync();
        Assert.True(initial);
        Assert.False(observed.Current.Status.SafeToShutdown);
        var initialStatus = observed.Current.Status;
        changeHandler!.Invoke();
        changeHandler.Invoke();
        Assert.Same(initialStatus, runtime.Status);

        safeToShutdown = true;
        changeHandler.Invoke();

        var next = await observed.MoveNextAsync();
        Assert.True(next);
        Assert.True(observed.Current.Status.SafeToShutdown);
        Assert.Equal(initialStatus.Sequence + 1, observed.Current.Status.Sequence);
        Assert.Equal(default, observed.Current.Loss);
        Assert.Same(observed.Current.Status, runtime.Status);
    }

    [Fact]
    public async Task CoreLifecycleRuntime_Shutdown_IsTerminalOnce_WithoutAspNetHost()
    {
        using var fixture = Create();
        fixture.Runtime.MarkServing();
        fixture.Executor.Complete.TrySetResult(null);

        var first = await fixture.Runtime.ShutdownAsync();
        var replay = await fixture.Runtime.ShutdownAsync();

        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, first.Outcome);
        Assert.Equal(first, replay);
        Assert.Equal(1, fixture.Executor.ShutdownRequestCount);
        Assert.Equal(1, fixture.Executor.ExecuteCount);
    }

    [Fact]
    public async Task Runtime_Status_And_Reset_Expose_One_Host_Capacity_Epoch()
    {
        await using var context = new ZLinkDotNetBackendAdapterFactory().CreateRuntimeContext();
        const ulong budgetBytes = 2 * 1024 * 1024;
        context.ConfigureCoreHwm(AutoHwmProfile.LowLatency, memoryLimitBytes: 0, budgetBytes);
        var configuration = new ZLinkInboundDispatchOptionsModel
        {
            CoreHwmProfile = ZLinkCoreHwmProfile.LowLatency,
            CoreHwmBudgetBytes = budgetBytes,
            MaxQueuedApplicationJobs = 8,
        };
        using var queue = new ZLinkApplicationJobQueue(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                configuration.ApplicationJobQueueProfile,
                configuration.MaxQueuedApplicationJobs,
                4
            )
        );
        var capacity = new ZLinkHostCapacityProjection(context, configuration, queue);
        var executor = new MaintenanceExecutor();
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException(),
            capacitySnapshot: () => capacity.GetStatus(),
            resetCapacityMetrics: capacity.ResetMetrics
        );
        runtime.MarkServing();

        var before = runtime.Status.Capacity;
        Assert.Equal(budgetBytes, before.CoreHwm.ConfiguredBudgetBytes);
        Assert.Equal(8UL, before.ApplicationJobQueue.EffectiveMaxQueuedApplicationJobs);

        runtime.ResetCapacityMetrics();
        var after = runtime.Status.Capacity;

        Assert.True(after.MeasurementEpoch > before.MeasurementEpoch);
        Assert.Equal(before.CoreHwm.EffectiveBudgetBytes, after.CoreHwm.EffectiveBudgetBytes);
    }

    [Fact]
    public void Runtime_Without_Active_Capacity_Reports_Default_And_Rejects_Reset()
    {
        using var fixture = Create();

        Assert.Equal(default, fixture.Runtime.Status.Capacity);
        Assert.Throws<InvalidOperationException>(fixture.Runtime.ResetCapacityMetrics);
    }

    [Fact]
    public async Task Planned_maintenance_relocates_without_stopping_the_host()
    {
        using var fixture = Create(sourceApplicationVersion: 7);
        fixture.Runtime.MarkServing();
        fixture.Executor.Complete.TrySetResult(null);

        var result = await fixture.Runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        Assert.Equal(7, result.TargetApplicationVersion);
        Assert.Equal(ZLinkFrameworkRuntimeState.Relocated, fixture.Runtime.Status.State);
        Assert.Null(fixture.Runtime.Status.TerminationResult);
        Assert.Equal(ZLinkFrameworkLifecycleIntent.Relocate, fixture.Executor.Intent);
    }

    [Fact]
    public async Task Planned_maintenance_cutover_keeps_the_admission_flow_after_detach()
    {
        const string flowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
        string? observedFlowId = null;
        using var fixture = Create(
            (_, _, _) =>
            {
                observedFlowId = ZLinkFlowContext.Current?.FlowId;
                return ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null);
            },
            flowCaptureEnabled: static () => true
        );
        fixture.Runtime.MarkServing();
        fixture.Executor.Complete.TrySetResult(null);

        Task<ZLinkFrameworkRelocationResult> relocation;
        using (ZLinkFlowContext.EnterExisting(flowId, ZLinkFlowOrigin.Application))
        {
            relocation = fixture
                .Runtime.RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    }
                )
                .AsTask();
        }

        await relocation;

        Assert.Equal(flowId, observedFlowId);
    }

    [Fact]
    public async Task Planned_maintenance_cutover_does_not_propagate_flow_when_capture_is_off()
    {
        const string flowId = "0196f7c2-4cb4-7cc8-89d4-2d6aee6fca2d";
        string? observedFlowId = flowId;
        using var fixture = Create(
            (_, _, _) =>
            {
                observedFlowId = ZLinkFlowContext.Current?.FlowId;
                return ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null);
            }
        );
        fixture.Runtime.MarkServing();
        fixture.Executor.Complete.TrySetResult(null);

        using (ZLinkFlowContext.EnterExisting(flowId, ZLinkFlowOrigin.Application))
            await fixture.Runtime.RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                }
            );

        Assert.Null(observedFlowId);
    }

    [Fact]
    public async Task Shutdown_is_a_separate_operation_after_relocation()
    {
        using var fixture = Create(sourceApplicationVersion: 7);
        fixture.Runtime.MarkServing();
        fixture.Executor.Complete.TrySetResult(null);
        await fixture.Runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        var result = await fixture.Runtime.ShutdownAsync();

        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, fixture.Runtime.Status.State);
        Assert.Equal(2, fixture.Executor.ExecuteCount);
        Assert.Equal(ZLinkFrameworkLifecycleIntent.Shutdown, fixture.Executor.Intent);
    }

    [Fact]
    public async Task Rolling_update_requires_a_newer_exact_target_version()
    {
        using var fixture = Create(sourceApplicationVersion: 7);
        fixture.Runtime.MarkServing();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            fixture
                .Runtime.RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.RollingUpdate,
                        TargetApplicationVersion = 7,
                    }
                )
                .AsTask()
        );
        await Assert.ThrowsAsync<ArgumentException>(() =>
            fixture
                .Runtime.RelocateAsync(
                    new ZLinkFrameworkRelocationOptions
                    {
                        Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                        TargetApplicationVersion = 8,
                    }
                )
                .AsTask()
        );
    }

    [Fact]
    public async Task Preflight_blocker_keeps_the_host_serving()
    {
        using var fixture = Create(
            static (_, _, _) =>
                ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(
                    ZLinkFrameworkRelocationReason.TargetUnavailable
                )
        );
        fixture.Runtime.MarkServing();

        var result = await fixture.Runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.TargetUnavailable, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, fixture.Runtime.Status.State);
        Assert.Null(fixture.Runtime.Status.RelocationResult);
    }

    [Fact]
    public async Task Target_wait_deadline_preserves_target_unavailable_reason()
    {
        using var cancellation = new CancellationTokenSource();
        var wait = ZLinkFrameworkRuntime
            .WaitForTargetAvailabilityAsync(TimeSpan.FromHours(1), cancellation.Token)
            .AsTask();

        cancellation.Cancel();

        Assert.Equal(ZLinkFrameworkRelocationReason.TargetUnavailable, await wait);
    }

    [Fact]
    public async Task RelocatingPublicationFailureReportsCauseWithoutLogger()
    {
        var failures = new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter();
        var expected = new IOException("descriptor publication failed");
        var executor = new MaintenanceExecutor();
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            failures,
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            _ => ValueTask.FromException<bool>(expected),
            static (_, _) => throw new NotSupportedException(),
            sourceApplicationVersion: 7
        );
        runtime.MarkServing();

        var result = await runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        Assert.Equal(ZLinkFrameworkRelocationReason.StoreUnavailable, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, runtime.Status.State);
        Assert.Same(expected, Assert.Single(failures.Failures));
    }

    [Fact]
    public async Task Partial_retiring_publication_failure_keeps_the_host_fail_closed()
    {
        var executor = new MaintenanceExecutor();
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ =>
                ValueTask.FromException<bool>(
                    new ZLinkRetiringPublicationRollbackException([
                        new InvalidOperationException("descriptor rollback failed"),
                    ])
                ),
            static (_, _) => throw new NotSupportedException(),
            sourceApplicationVersion: 7
        );
        runtime.MarkServing();

        var result = await runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, runtime.Status.State);
        Assert.False(runtime.Status.AcceptingWork);
        Assert.Equal(
            ZLinkFrameworkTerminationOutcome.ForceStopped,
            runtime.Status.TerminationResult?.Outcome
        );
        Assert.Equal(
            ZLinkFrameworkTerminationReason.TeardownFailed,
            runtime.Status.TerminationResult?.Reason
        );
    }

    [Theory]
    [InlineData(ZLinkFrameworkRelocationMode.PlannedMaintenance, null, 7L)]
    [InlineData(ZLinkFrameworkRelocationMode.RollingUpdate, 8L, 8L)]
    public async Task Preflight_receives_mode_and_exact_effective_target_version(
        ZLinkFrameworkRelocationMode mode,
        long? requestedVersion,
        long expectedVersion
    )
    {
        var fixturePath = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/canonical-wire-regressions-v1.json"
        );
        using var wireFixture = System.Text.Json.JsonDocument.Parse(File.ReadAllText(fixturePath));
        var target = wireFixture.RootElement.GetProperty("A");
        var fixtureSourceVersion = long.Parse(
            target.GetProperty("sourceApplicationVersion").GetString()!
        );
        var fixtureTargetVersion = long.Parse(
            target.GetProperty("targetApplicationVersion").GetString()!
        );
        ZLinkFrameworkRelocationMode? observedMode = null;
        long? observedVersion = null;
        using var fixture = Create(
            (candidateMode, candidateVersion, _) =>
            {
                observedMode = candidateMode;
                observedVersion = candidateVersion;
                return ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(
                    ZLinkFrameworkRelocationReason.TargetUnavailable
                );
            },
            sourceApplicationVersion: fixtureSourceVersion
        );
        fixture.Runtime.MarkServing();

        var result = await fixture.Runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = mode,
                TargetApplicationVersion = requestedVersion,
            }
        );

        Assert.Equal(mode, observedMode);
        Assert.Equal(expectedVersion, observedVersion);
        if (mode == ZLinkFrameworkRelocationMode.RollingUpdate)
            Assert.Equal(fixtureTargetVersion, observedVersion);
        Assert.Equal(ZLinkFrameworkRelocationReason.TargetUnavailable, result.Reason);
    }

    [Theory]
    [InlineData(ZLinkFrameworkRelocationMode.PlannedMaintenance, 7, 6, false)]
    [InlineData(ZLinkFrameworkRelocationMode.PlannedMaintenance, 7, 7, true)]
    [InlineData(ZLinkFrameworkRelocationMode.PlannedMaintenance, 7, 8, false)]
    [InlineData(ZLinkFrameworkRelocationMode.RollingUpdate, 9, 8, false)]
    [InlineData(ZLinkFrameworkRelocationMode.RollingUpdate, 9, 9, true)]
    [InlineData(ZLinkFrameworkRelocationMode.RollingUpdate, 9, 10, false)]
    public void Target_selection_never_uses_lower_or_higher_version_fallback(
        ZLinkFrameworkRelocationMode mode,
        long exactTargetVersion,
        long candidateVersion,
        bool expected
    )
    {
        var selection = new ZLinkRelocationTargetSelection(mode, exactTargetVersion);

        Assert.Equal(expected, selection.Matches(candidateVersion));
    }

    [Fact]
    public async Task Relocate_before_serving_is_blocked_but_shutdown_is_allowed()
    {
        using var fixture = Create();
        fixture.Executor.Complete.TrySetResult(null);

        var blocked = await fixture.Runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );
        var stopped = await fixture.Runtime.ShutdownAsync();

        Assert.Equal(ZLinkFrameworkRelocationReason.RuntimeNotReady, blocked.Reason);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, stopped.Outcome);
        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, fixture.Runtime.Status.State);
    }

    [Fact]
    public async Task Observe_reports_the_latest_relocated_status()
    {
        using var fixture = Create();
        fixture.Runtime.MarkServing();
        var observed = new List<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>>();
        using var stop = new CancellationTokenSource();
        var observer = Task.Run(async () =>
        {
            await foreach (var status in fixture.Runtime.ObserveAsync(stop.Token))
            {
                observed.Add(status);
                if (status.Status.State == ZLinkFrameworkRuntimeState.Relocated)
                    break;
            }
        });

        fixture.Executor.Complete.TrySetResult(null);
        await fixture.Runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );
        await observer.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Contains(
            observed,
            status => status.Status.State == ZLinkFrameworkRuntimeState.Relocated
        );
    }

    [Fact]
    public async Task Observe_preserves_transient_blocked_relocation_result()
    {
        using var fixture = Create(
            static (_, _, _) =>
                ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(
                    ZLinkFrameworkRelocationReason.TargetUnavailable
                )
        );
        fixture.Runtime.MarkServing();
        await using var observer = fixture.Runtime.ObserveAsync().GetAsyncEnumerator();

        Assert.True(await observer.MoveNextAsync());
        var relocation = fixture.Runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus> terminal;
        do
        {
            Assert.True(await observer.MoveNextAsync());
            terminal = observer.Current;
        } while (terminal.Status.RelocationResult is null);

        var result = await relocation;
        Assert.Equal(ZLinkFrameworkRelocationReason.TargetUnavailable, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Serving, fixture.Runtime.Status.State);
        Assert.Null(fixture.Runtime.Status.RelocationResult);
        Assert.Equal(result, terminal.Status.RelocationResult);
        Assert.True(terminal.Status.Sequence > 0);
    }

    [Fact]
    public async Task Relocated_runtime_replays_the_first_terminal_result_for_every_intent()
    {
        using var fixture = Create(sourceApplicationVersion: 7);
        fixture.Runtime.MarkServing();
        fixture.Executor.Complete.TrySetResult(null);
        var rollingOptions = new ZLinkFrameworkRelocationOptions
        {
            Mode = ZLinkFrameworkRelocationMode.RollingUpdate,
            TargetApplicationVersion = 8,
        };

        var first = await fixture.Runtime.RelocateAsync(rollingOptions);
        var replay = await fixture.Runtime.RelocateAsync(rollingOptions);
        var planned = await fixture.Runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        Assert.Equal(first, replay);
        Assert.Equal(first, planned);
        Assert.Equal(ZLinkFrameworkRelocationMode.RollingUpdate, planned.Mode);
        Assert.Equal(8, planned.TargetApplicationVersion);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, planned.Outcome);
        Assert.Equal(1, fixture.Executor.ExecuteCount);
    }

    [Fact]
    public async Task Shutdown_cancellation_callback_can_observe_runtime_while_preflight_finishes()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var finishPreflight = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        ZLinkFrameworkMaintenanceRuntime? runtime = null;
        using var fixture = Create(
            async (_, _, cancellationToken) =>
            {
                using var registration = cancellationToken.Register(() =>
                {
                    Assert.Equal(ZLinkFrameworkRuntimeState.Draining, runtime!.Status.State);
                    cancelled.TrySetResult();
                });
                entered.TrySetResult();
                await finishPreflight.Task;
                cancellationToken.ThrowIfCancellationRequested();
                return null;
            }
        );
        runtime = fixture.Runtime;
        runtime.MarkServing();
        var relocation = runtime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                }
            )
            .AsTask();
        await entered.Task;

        var shutdown = runtime.ShutdownAsync().AsTask();
        await cancelled.Task;
        finishPreflight.TrySetResult();
        fixture.Executor.Complete.TrySetResult(null);

        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, (await relocation).Reason);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, (await shutdown).Outcome);
    }

    [Fact]
    public async Task Host_outbound_drain_signal_is_cancelled_at_the_Draining_transition()
    {
        using var fixture = Create();
        fixture.Runtime.MarkServing();
        var outboundDraining = fixture.Drain.OutboundDrainingToken;
        fixture.Drain.ResetOutboundDrainingSignal();
        Assert.Equal(outboundDraining, fixture.Drain.OutboundDrainingToken);

        var shutdown = fixture.Runtime.ShutdownAsync().AsTask();

        Assert.Equal(ZLinkFrameworkRuntimeState.Draining, fixture.Runtime.Status.State);
        Assert.True(outboundDraining.IsCancellationRequested);
        fixture.Executor.Complete.TrySetResult(null);
        await shutdown;
        fixture.Drain.ResetOutboundDrainingSignal();
        Assert.False(fixture.Drain.OutboundDrainingToken.IsCancellationRequested);
        Assert.NotEqual(outboundDraining, fixture.Drain.OutboundDrainingToken);
    }

    [Fact]
    public async Task Shutdown_cancels_only_the_shared_relocation_operation_not_its_waiters()
    {
        var preflightEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var fixture = Create(
            async (_, _, cancellationToken) =>
            {
                preflightEntered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                return null;
            }
        );
        fixture.Runtime.MarkServing();
        fixture.Executor.Complete.TrySetResult(null);
        var options = new ZLinkFrameworkRelocationOptions
        {
            Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            Deadline = TimeSpan.FromSeconds(30),
        };

        var primary = fixture.Runtime.RelocateAsync(options).AsTask();
        await preflightEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        using var cancelledWaiter = new CancellationTokenSource();
        var waiter = fixture.Runtime.RelocateAsync(options, cancelledWaiter.Token).AsTask();
        cancelledWaiter.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiter);

        var shutdown = fixture.Runtime.ShutdownAsync().AsTask();
        var relocationResult = await primary;
        var shutdownResult = await shutdown;
        var relocationReplay = await fixture.Runtime.RelocateAsync(options);
        var shutdownReplay = await fixture.Runtime.ShutdownAsync();

        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, relocationResult.Reason);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocationResult.Outcome);
        Assert.Equal(relocationResult, relocationReplay);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdownResult.Outcome);
        Assert.Equal(shutdownResult, shutdownReplay);
        Assert.Equal(1, fixture.Executor.ExecuteCount);
    }

    [Fact]
    public async Task Concurrent_relocation_with_a_different_deadline_joins_the_running_operation()
    {
        using var fixture = Create();
        fixture.Runtime.MarkServing();

        var first = fixture
            .Runtime.RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(30),
                }
            )
            .AsTask();
        await fixture.Executor.Started.Task.WaitAsync(TimeSpan.FromSeconds(2));

        // Same mode and effective target application version, different deadline:
        // the concurrent call joins the running operation and shares its terminal
        // result; its deadline neither extends nor shortens the operation.
        var second = fixture
            .Runtime.RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(45),
                }
            )
            .AsTask();
        Assert.False(second.IsCompleted);

        fixture.Executor.Complete.TrySetResult(null);
        var firstResult = await first;
        var secondResult = await second;

        Assert.Equal(firstResult, secondResult);
        Assert.NotEqual(ZLinkFrameworkRelocationReason.OperationInProgress, secondResult.Reason);
        Assert.Equal(1, fixture.Executor.ExecuteCount);
    }

    [Fact]
    public async Task Rejected_concurrent_relocation_reports_the_requested_target_version()
    {
        using var fixture = Create(sourceApplicationVersion: 3);
        fixture.Runtime.MarkServing();

        var first = fixture
            .Runtime.RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(30),
                }
            )
            .AsTask();
        await fixture.Executor.Started.Task.WaitAsync(TimeSpan.FromSeconds(2));

        // Different mode and effective target: rejected with OperationInProgress.
        // The result reflects the valid option the rejected call requested
        // (rolling update to version 7), not the running operation's target (3).
        var rejected = await fixture.Runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.RollingUpdate,
                TargetApplicationVersion = 7,
                Deadline = TimeSpan.FromSeconds(45),
            }
        );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, rejected.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.OperationInProgress, rejected.Reason);
        Assert.Equal(ZLinkFrameworkRelocationMode.RollingUpdate, rejected.Mode);
        Assert.Equal(7, rejected.TargetApplicationVersion);

        fixture.Executor.Complete.TrySetResult(null);
        await first;
    }

    [Fact]
    public async Task Shutdown_after_relocating_seals_immediately_and_starts_no_next_unit()
    {
        using var fixture = Create();
        fixture.Runtime.MarkServing();
        var options = new ZLinkFrameworkRelocationOptions
        {
            Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            Deadline = TimeSpan.FromSeconds(30),
        };

        var relocation = fixture.Runtime.RelocateAsync(options).AsTask();
        await fixture.Executor.Started.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var shutdown = fixture.Runtime.ShutdownAsync(TimeSpan.FromSeconds(2)).AsTask();

        Assert.Equal(ZLinkFrameworkRuntimeState.Draining, fixture.Runtime.Status.State);
        Assert.Equal(1, fixture.Executor.ShutdownRequestCount);

        var relocationResult = await relocation;
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocationResult.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, relocationResult.Reason);

        fixture.Executor.Complete.TrySetResult(null);
        var shutdownResult = await shutdown;
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdownResult.Outcome);
        Assert.Equal(2, fixture.Executor.ExecuteCount);
    }

    [Fact]
    public async Task Shutdown_force_stop_deadline_remains_public_deadline_exceeded()
    {
        using var fixture = Create();
        fixture.Runtime.MarkServing();
        fixture.Executor.CancelForceStop = true;

        var result = await fixture.Runtime.ShutdownAsync(TimeSpan.FromMilliseconds(20));

        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, result.Reason);
    }

    [Fact]
    public async Task Shutdown_expired_before_drain_still_invokes_force_stop()
    {
        using var fixture = Create();
        fixture.Runtime.MarkServing();

        // 05-host-relocation-flow.ko.md §14: an expired shutdown deadline
        // still requires bounded teardown before DeadlineExceeded is published.
        // One tick expires before drain admission, even if the CTS callback
        // has not yet obtained a ThreadPool worker.
        var result = await fixture.Runtime.ShutdownAsync(TimeSpan.FromTicks(1));

        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, result.Reason);
        Assert.Equal(0, fixture.Executor.ExecuteCount);
        Assert.Equal(1, fixture.Executor.ForceStopCount);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, fixture.Executor.ForceStopReason);
    }

    [Fact]
    public async Task Shutdown_expired_before_drain_cancels_force_stop_with_deadline_token()
    {
        using var fixture = Create();
        fixture.Runtime.MarkServing();
        fixture.Executor.CancelForceStop = true;

        var result = await fixture
            .Runtime.ShutdownAsync(TimeSpan.FromTicks(1))
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.DeadlineExceeded, result.Reason);
        Assert.Equal(0, fixture.Executor.ExecuteCount);
        Assert.Equal(1, fixture.Executor.ForceStopCount);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, fixture.Executor.ForceStopReason);
    }

    private static Fixture Create(
        Func<
            ZLinkFrameworkRelocationMode,
            long,
            CancellationToken,
            ValueTask<ZLinkFrameworkRelocationReason?>
        >? preflight = null,
        long sourceApplicationVersion = 0,
        Func<bool>? flowCaptureEnabled = null,
        Microsoft.Extensions.Logging.ILogger<ZLinkFrameworkMaintenanceRuntime>? logger = null
    )
    {
        var executor = new MaintenanceExecutor();
        var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            preflight
                ?? (
                    static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null)
                ),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException(),
            sourceApplicationVersion,
            logger: logger,
            flowCaptureEnabled: flowCaptureEnabled
        );
        return new Fixture(runtime, drain, executor);
    }

    private sealed record Fixture(
        ZLinkFrameworkMaintenanceRuntime Runtime,
        ZLinkDrainCoordinator Drain,
        MaintenanceExecutor Executor
    ) : IDisposable
    {
        public void Dispose()
        {
            Runtime.Dispose();
            Drain.Dispose();
        }
    }

    private sealed class MaintenanceExecutor : IZLinkDrainExecutor
    {
        public TaskCompletionSource<ZLinkDrainForceReason?> Complete { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private TaskCompletionSource ShutdownRequested { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int ExecuteCount { get; private set; }

        public int ShutdownRequestCount { get; private set; }

        public ZLinkFrameworkLifecycleIntent? Intent { get; private set; }

        public bool CancelForceStop { get; set; }

        public int ForceStopCount { get; private set; }

        public ZLinkDrainForceReason? ForceStopReason { get; private set; }

        public void RequestShutdown(TimeSpan deadline)
        {
            _ = deadline;
            ShutdownRequestCount++;
            ShutdownRequested.TrySetResult();
        }

        public ValueTask<ZLinkDrainForceReason?> ExecuteAsync(
            TimeSpan deadline,
            CancellationToken deadlineToken
        ) => ExecuteAsync(ZLinkFrameworkLifecycleIntent.Shutdown, deadline, deadlineToken);

        public async ValueTask<ZLinkDrainForceReason?> ExecuteAsync(
            ZLinkFrameworkLifecycleIntent intent,
            TimeSpan deadline,
            CancellationToken deadlineToken
        )
        {
            _ = deadline;
            Intent = intent;
            ExecuteCount++;
            Started.TrySetResult();
            if (intent == ZLinkFrameworkLifecycleIntent.Relocate)
            {
                var first = await Task.WhenAny(Complete.Task, ShutdownRequested.Task)
                    .ConfigureAwait(false);
                if (ReferenceEquals(first, ShutdownRequested.Task))
                    throw new ZLinkDrainBlockedException(
                        ZLinkFrameworkRelocationReason.ShutdownRequested
                    );
            }
            return await Complete.Task.WaitAsync(deadlineToken).ConfigureAwait(false);
        }

        public async ValueTask ForceStopAsync(
            ZLinkDrainForceReason reason,
            CancellationToken cancellationToken
        )
        {
            ForceStopCount++;
            ForceStopReason = reason;
            if (CancelForceStop)
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task Authority_exhaustion_during_relocation_ends_in_error_without_restoring_serving(
        int committedBeforeError
    )
    {
        var restoreServingCalls = 0;
        var reopenAdmissionCalls = 0;
        var pass = 0;
        var operations = CreateRelocationTestOperations(
            _ =>
            {
                pass++;
                if (committedBeforeError > 0 && pass == 1)
                    return ValueTask.FromResult(
                        new ZLinkRelocationWorkloadDrainResult(
                            Completed: false,
                            TerminalReason: null,
                            CommittedUnitCount: (ulong)committedBeforeError,
                            SourceTerminalized: true,
                            CommitKnowledge: ZLinkRelocationCommitKnowledge.Committed
                        )
                    );
                return ValueTask.FromException<ZLinkRelocationWorkloadDrainResult>(
                    new ZLinkAuthorityGenerationExhaustedException("authority generation exhausted")
                );
            },
            () => restoreServingCalls++,
            () => reopenAdmissionCalls++
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        var observedStates = new List<ZLinkFrameworkRuntimeState>();
        hostLifecycle.Changed += state =>
        {
            lock (observedStates)
                observedStates.Add(state);
        };
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            hostLifecycle,
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );
        runtime.MarkServing();

        var result = await runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Error, runtime.Status.State);
        Assert.Equal(0, restoreServingCalls);
        Assert.Equal(0, reopenAdmissionCalls);
        var relocatingIndex = observedStates.IndexOf(ZLinkFrameworkRuntimeState.Relocating);
        Assert.True(relocatingIndex >= 0);
        Assert.DoesNotContain(
            ZLinkFrameworkRuntimeState.Serving,
            observedStates.Skip(relocatingIndex)
        );
    }

    [Fact]
    public async Task Partial_commit_with_terminal_failure_ends_in_error_without_restoring_serving()
    {
        var restoreServingCalls = 0;
        var reopenAdmissionCalls = 0;
        var workloadCoordinator = new ZLinkRelocationWorkloadCoordinator(
            static (phase, _) =>
                ValueTask.FromResult(
                    phase == ZLinkSpotRelocationPhase.PerActorShells
                        ? new ZLinkSpotDrainResult(
                            true,
                            1,
                            null,
                            ZLinkRelocationCommitKnowledge.Committed,
                            true
                        )
                        : new ZLinkSpotDrainResult(
                            false,
                            0,
                            ZLinkFrameworkRelocationReason.RelocationFailed,
                            ZLinkRelocationCommitKnowledge.NotCommitted,
                            true
                        )
                ),
            static (_, _) =>
                ValueTask.FromResult(
                    new ZLinkActorDrainResult(
                        true,
                        null,
                        0,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                )
        );
        var operations = CreateRelocationTestOperations(
            control => workloadCoordinator.DrainAsync(control),
            () => restoreServingCalls++,
            () => reopenAdmissionCalls++
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );
        runtime.MarkServing();

        var result = await runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, result.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Error, runtime.Status.State);
        Assert.Equal(0, restoreServingCalls);
        Assert.Equal(0, reopenAdmissionCalls);
    }

    [Theory]
    [InlineData("partial_commit")]
    [InlineData("unknown_commit")]
    [InlineData("authority_exhaustion")]
    public async Task Shutdown_after_committed_unit_preserves_draining_without_error_or_serving(
        string failureKind
    )
    {
        var restoreServingCalls = 0;
        var reopenAdmissionCalls = 0;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pass = 0;
        var operations = CreateRelocationTestOperations(
            async _ =>
            {
                pass++;
                if (failureKind == "authority_exhaustion" && pass == 1)
                    return new ZLinkRelocationWorkloadDrainResult(
                        Completed: false,
                        TerminalReason: null,
                        CommittedUnitCount: 1,
                        SourceTerminalized: true,
                        CommitKnowledge: ZLinkRelocationCommitKnowledge.Committed
                    );
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
                if (failureKind == "authority_exhaustion")
                    throw new ZLinkAuthorityGenerationExhaustedException(
                        "authority generation exhausted"
                    );
                var unknown = failureKind == "unknown_commit";
                return new ZLinkRelocationWorkloadDrainResult(
                    Completed: false,
                    TerminalReason: ZLinkFrameworkRelocationReason.RelocationFailed,
                    CommittedUnitCount: 1,
                    SourceTerminalized: !unknown,
                    CommitKnowledge: unknown
                        ? ZLinkRelocationCommitKnowledge.Unknown
                        : ZLinkRelocationCommitKnowledge.Committed
                );
            },
            () => restoreServingCalls++,
            () => reopenAdmissionCalls++
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        var observedStates = new List<ZLinkFrameworkRuntimeState>();
        hostLifecycle.Changed += state =>
        {
            lock (observedStates)
                observedStates.Add(state);
        };
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            hostLifecycle,
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );
        runtime.MarkServing();

        var relocateTask = runtime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                }
            )
            .AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var shutdownTask = runtime.ShutdownAsync(TimeSpan.FromSeconds(5)).AsTask();
        release.TrySetResult();

        var relocateResult = await relocateTask;
        var shutdownResult = await shutdownTask;

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocateResult.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, relocateResult.Reason);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdownResult.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.None, shutdownResult.Reason);
        Assert.Equal(0, restoreServingCalls);
        Assert.Equal(0, reopenAdmissionCalls);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Error, observedStates);
        var drainingIndex = observedStates.IndexOf(ZLinkFrameworkRuntimeState.Draining);
        Assert.True(drainingIndex >= 0);
        Assert.DoesNotContain(
            ZLinkFrameworkRuntimeState.Serving,
            observedStates.Skip(drainingIndex)
        );
    }

    [Fact]
    public async Task Shutdown_during_relocated_admission_seal_prevents_relocated_result()
    {
        var sealEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseSeal = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var operations = CreateRelocationTestOperations(
            static _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        Completed: true,
                        TerminalReason: null,
                        CommittedUnitCount: 1,
                        SourceTerminalized: true,
                        CommitKnowledge: ZLinkRelocationCommitKnowledge.Committed
                    )
                ),
            static () => { },
            static () => { }
        ) with
        {
            SealRelocatedAdmissions = _ =>
            {
                sealEntered.TrySetResult();
                releaseSeal.Task.GetAwaiter().GetResult();
            },
        };
        using var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        var observedStates = new List<ZLinkFrameworkRuntimeState>();
        hostLifecycle.Changed += state =>
        {
            lock (observedStates)
                observedStates.Add(state);
        };
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            hostLifecycle,
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );
        runtime.MarkServing();

        var relocateTask = runtime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                }
            )
            .AsTask();
        await sealEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var shutdownTask = runtime.ShutdownAsync(TimeSpan.FromSeconds(5)).AsTask();
        Assert.Equal(ZLinkFrameworkRuntimeState.Draining, runtime.Status.State);
        releaseSeal.TrySetResult();

        var relocateResult = await relocateTask;
        var shutdownResult = await shutdownTask;

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocateResult.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, relocateResult.Reason);
        Assert.Equal(
            ZLinkFrameworkRelocationOutcome.Blocked,
            runtime.Status.RelocationResult!.Value.Outcome
        );
        Assert.Equal(
            ZLinkFrameworkRelocationReason.ShutdownRequested,
            runtime.Status.RelocationResult.Value.Reason
        );
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdownResult.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.None, shutdownResult.Reason);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocated, observedStates);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Error, observedStates);
        var drainingIndex = observedStates.IndexOf(ZLinkFrameworkRuntimeState.Draining);
        Assert.True(drainingIndex >= 0);
        Assert.DoesNotContain(
            ZLinkFrameworkRuntimeState.Serving,
            observedStates.Skip(drainingIndex)
        );
    }

    [Fact]
    public async Task Shutdown_after_relocating_descriptor_publication_does_not_enter_relocating()
    {
        var publishEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releasePublish = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var drainEntered = false;
        var operations = CreateRelocationTestOperations(
            _ =>
            {
                drainEntered = true;
                return ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        Completed: true,
                        TerminalReason: null,
                        CommittedUnitCount: 0,
                        SourceTerminalized: true,
                        CommitKnowledge: ZLinkRelocationCommitKnowledge.NotCommitted
                    )
                );
            },
            static () => { },
            static () => { }
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        var observedStates = new List<ZLinkFrameworkRuntimeState>();
        hostLifecycle.Changed += state =>
        {
            lock (observedStates)
                observedStates.Add(state);
        };
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            hostLifecycle,
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            async _ =>
            {
                publishEntered.TrySetResult();
                await releasePublish.Task.ConfigureAwait(false);
                return true;
            },
            static (_, _) => throw new NotSupportedException()
        );
        runtime.MarkServing();

        var relocateTask = runtime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                }
            )
            .AsTask();
        await publishEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var shutdownTask = runtime.ShutdownAsync(TimeSpan.FromSeconds(5)).AsTask();
        Assert.Equal(ZLinkFrameworkRuntimeState.Draining, runtime.Status.State);
        releasePublish.TrySetResult();

        var relocateResult = await relocateTask;
        var shutdownResult = await shutdownTask;

        Assert.False(drainEntered);
        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocateResult.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, relocateResult.Reason);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdownResult.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.None, shutdownResult.Reason);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocating, observedStates);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocated, observedStates);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Error, observedStates);
    }

    [Theory]
    [InlineData("partial_commit")]
    [InlineData("unknown_commit")]
    [InlineData("authority_exhaustion")]
    public async Task Error_after_relocation_failure_defers_cleanup_until_shutdown(
        string failureKind
    )
    {
        var events = new List<(string Event, ZLinkFrameworkRuntimeState State)>();
        var restoreServingCalls = 0;
        var reopenAdmissionCalls = 0;
        ZLinkFrameworkMaintenanceRuntime? runtime = null;
        void Record(string name)
        {
            lock (events)
                events.Add((name, runtime!.Status.State));
        }

        var operations = new ZLinkDrainExecutionOperations(
            HasAutoConnect: true,
            HasLocationRuntime: true,
            QuiesceServingChannels: static _ => ValueTask.FromResult(true),
            MarkDraining: static _ => ValueTask.FromResult(true),
            RestoreServing: _ =>
            {
                restoreServingCalls++;
                return ValueTask.FromResult(true);
            },
            SealApplicationAdmissions: static (_, _) => { },
            SealRelocatedAdmissions: static _ => { },
            PublishDrainingToPeers: static () => { },
            WaitForAcceptedOperations: static () => Task.CompletedTask,
            WaitForAcceptedActorHandoffs: static _ => Task.CompletedTask,
            DrainSpots: static (_, _, _, _) =>
                ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        0,
                        null,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                ),
            DrainRelocationWorkloads: _ =>
            {
                if (failureKind == "authority_exhaustion")
                    return ValueTask.FromException<ZLinkRelocationWorkloadDrainResult>(
                        new ZLinkAuthorityGenerationExhaustedException(
                            "authority generation exhausted"
                        )
                    );
                var unknown = failureKind == "unknown_commit";
                return ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        Completed: false,
                        TerminalReason: ZLinkFrameworkRelocationReason.RelocationFailed,
                        CommittedUnitCount: 1,
                        SourceTerminalized: !unknown,
                        CommitKnowledge: unknown
                            ? ZLinkRelocationCommitKnowledge.Unknown
                            : ZLinkRelocationCommitKnowledge.Committed
                    )
                );
            },
            DrainStreamSessions: static (_, _) => ValueTask.FromResult(true),
            FreezeOwnerWrites: _ =>
            {
                Record("freeze-owner-writes");
                return ValueTask.CompletedTask;
            },
            CleanupOwner: _ =>
            {
                Record("cleanup-owner");
                return ValueTask.CompletedTask;
            },
            GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
            StopRuntime: (_, _, _) =>
            {
                Record("stop-runtime");
                return ValueTask.CompletedTask;
            },
            ForceStopRuntime: _ =>
            {
                Record("force-stop-runtime");
                return ValueTask.CompletedTask;
            },
            StopAutoConnect: _ =>
            {
                Record("stop-auto-connect");
                return ValueTask.CompletedTask;
            },
            StopLocation: _ =>
            {
                Record("stop-location");
                return ValueTask.CompletedTask;
            },
            CaptureRelocationFence: static () => new ZLinkRelocationAdmissionFence(1),
            AcquireRelocationRollback: static _ => new ZLinkRelocationRollbackLease(),
            ReopenRelocationAdmissions: (_, _) =>
            {
                reopenAdmissionCalls++;
                return true;
            }
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) },
            stopMeshMonitoring: () =>
            {
                Record("stop-mesh-monitoring");
                return Task.CompletedTask;
            }
        );
        using var drain = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );
        using var disposeRuntime = runtime;
        runtime.MarkServing();

        var relocateResult = await runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocateResult.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, relocateResult.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Error, runtime.Status.State);
        Assert.Equal(0, restoreServingCalls);
        Assert.Equal(0, reopenAdmissionCalls);
        Assert.Empty(events);

        var shutdownResult = await runtime.ShutdownAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, shutdownResult.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.None, shutdownResult.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, runtime.Status.State);
        Assert.Equal(
            [
                ("freeze-owner-writes", ZLinkFrameworkRuntimeState.Draining),
                ("stop-auto-connect", ZLinkFrameworkRuntimeState.Draining),
                ("cleanup-owner", ZLinkFrameworkRuntimeState.Draining),
                ("stop-mesh-monitoring", ZLinkFrameworkRuntimeState.Draining),
                ("stop-runtime", ZLinkFrameworkRuntimeState.Draining),
                ("stop-location", ZLinkFrameworkRuntimeState.Draining),
            ],
            events
        );
    }

    [Theory]
    [InlineData("false")]
    [InlineData("exception")]
    public async Task Unconfirmed_serving_rollback_force_stops_before_shutdown(
        string rollbackFailure
    )
    {
        var events = new List<string>();
        var restoreServingCalls = 0;
        var reopenAdmissionCalls = 0;
        var sealAdmissionCalls = 0;
        var expectedException = new IOException("serving restore failed");
        var failures = new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter();
        var admission = new ZLinkDrainAdmissionGate();
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        var observedStates = new List<ZLinkFrameworkRuntimeState>();
        hostLifecycle.Changed += state =>
        {
            lock (observedStates)
                observedStates.Add(state);
        };
        void Record(string name)
        {
            lock (events)
                events.Add(name);
        }

        var operations = new ZLinkDrainExecutionOperations(
            HasAutoConnect: true,
            HasLocationRuntime: true,
            QuiesceServingChannels: static _ => ValueTask.FromResult(true),
            MarkDraining: static _ => ValueTask.FromResult(true),
            RestoreServing: _ =>
            {
                Interlocked.Increment(ref restoreServingCalls);
                return rollbackFailure == "exception"
                    ? ValueTask.FromException<bool>(expectedException)
                    : ValueTask.FromResult(false);
            },
            SealApplicationAdmissions: (_, _) => Interlocked.Increment(ref sealAdmissionCalls),
            SealRelocatedAdmissions: static _ => { },
            PublishDrainingToPeers: static () => { },
            WaitForAcceptedOperations: static () => Task.CompletedTask,
            WaitForAcceptedActorHandoffs: static _ => Task.CompletedTask,
            DrainSpots: static (_, _, _, _) =>
                ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        0,
                        null,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                ),
            DrainRelocationWorkloads: static _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        Completed: false,
                        TerminalReason: ZLinkFrameworkRelocationReason.RelocationFailed,
                        CommittedUnitCount: 0,
                        SourceTerminalized: true,
                        CommitKnowledge: ZLinkRelocationCommitKnowledge.NotCommitted
                    )
                ),
            DrainStreamSessions: static (_, _) => ValueTask.FromResult(true),
            FreezeOwnerWrites: _ =>
            {
                Record("freeze-owner-writes");
                return ValueTask.CompletedTask;
            },
            CleanupOwner: _ =>
            {
                Record("cleanup-owner");
                return ValueTask.CompletedTask;
            },
            GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
            StopRuntime: (_, _, _) =>
            {
                Record("stop-runtime");
                return ValueTask.CompletedTask;
            },
            ForceStopRuntime: _ =>
            {
                Record("force-stop-runtime");
                return ValueTask.CompletedTask;
            },
            StopAutoConnect: _ =>
            {
                Record("stop-auto-connect");
                return ValueTask.CompletedTask;
            },
            StopLocation: _ =>
            {
                Record("stop-location");
                return ValueTask.CompletedTask;
            },
            CaptureRelocationFence: static () => new ZLinkRelocationAdmissionFence(1),
            AcquireRelocationRollback: static _ => new ZLinkRelocationRollbackLease(),
            ReopenRelocationAdmissions: (_, _) =>
            {
                Interlocked.Increment(ref reopenAdmissionCalls);
                return true;
            }
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            failures,
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) },
            stopMeshMonitoring: () =>
            {
                Record("stop-mesh-monitoring");
                return Task.CompletedTask;
            }
        );
        using var telemetrySubmission = new ZLinkTelemetrySubmission();
        var logger = new RecordingMaintenanceLogger();
        using var drain = new ZLinkDrainCoordinator(
            admission,
            executor,
            telemetrySubmission: telemetrySubmission
        );
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            failures,
            drain,
            hostLifecycle,
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException(),
            logger: logger,
            telemetrySubmission: telemetrySubmission
        );
        runtime.MarkServing();
        Assert.False(telemetrySubmission.Current.Retired);

        var relocateResult = await runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );
        MessageFlowDeliveryTests.WaitForDelivery();

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocateResult.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, relocateResult.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, runtime.Status.State);
        Assert.False(runtime.Status.IsReady);
        Assert.False(runtime.Status.AcceptingWork);
        Assert.Equal(
            ZLinkFrameworkTerminationOutcome.ForceStopped,
            runtime.Status.TerminationResult?.Outcome
        );
        Assert.Equal(
            ZLinkFrameworkTerminationReason.TeardownFailed,
            runtime.Status.TerminationResult?.Reason
        );
        Assert.True(telemetrySubmission.Current.Retired);
        Assert.Equal(1, logger.CountPrefix("zlink.runtime.host.termination_changed"));
        Assert.Equal(1, restoreServingCalls);
        Assert.Equal(0, reopenAdmissionCalls);
        Assert.Equal(1, sealAdmissionCalls);
        Assert.True(admission.IsDraining);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Error, observedStates);
        var relocatingIndex = observedStates.IndexOf(ZLinkFrameworkRuntimeState.Relocating);
        Assert.True(relocatingIndex >= 0);
        Assert.DoesNotContain(
            ZLinkFrameworkRuntimeState.Serving,
            observedStates.Skip(relocatingIndex)
        );
        Assert.Equal(
            [
                "stop-mesh-monitoring",
                "stop-auto-connect",
                "force-stop-runtime",
                "cleanup-owner",
                "stop-location",
            ],
            events
        );
        if (rollbackFailure == "exception")
            Assert.Same(expectedException, Assert.Single(failures.Failures));
        else
            Assert.Empty(failures.Failures);

        var shutdownResult = await runtime.ShutdownAsync(TimeSpan.FromSeconds(5));
        MessageFlowDeliveryTests.WaitForDelivery();

        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, shutdownResult.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.TeardownFailed, shutdownResult.Reason);
        Assert.Equal(5, events.Count);
        Assert.True(telemetrySubmission.Current.Retired);
        Assert.Equal(1, logger.CountPrefix("zlink.runtime.host.termination_changed"));
    }

    [Fact]
    public async Task Shutdown_during_retiring_publication_rollback_failure_owns_single_termination()
    {
        var events = new List<string>();
        var observedStates = new List<ZLinkFrameworkRuntimeState>();
        var observedStatuses = new List<ZLinkFrameworkRuntimeStatus>();
        var publishEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releasePublish = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var stoppedEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseStoppedLog = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var telemetrySubmission = new ZLinkTelemetrySubmission();
        var retiredDuringStopLocation = true;
        var logger = new RecordingMaintenanceLogger();
        var failures = new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter();
        var admission = new ZLinkDrainAdmissionGate();
        var hostLifecycle = new ZLinkFrameworkHostLifecycleState();
        hostLifecycle.Changed += state =>
        {
            lock (observedStates)
                observedStates.Add(state);
            if (state == ZLinkFrameworkRuntimeState.Stopped)
            {
                stoppedEntered.TrySetResult();
                Assert.True(releaseStoppedLog.Task.Wait(TimeSpan.FromSeconds(5)));
            }
        };
        void Record(string name)
        {
            lock (events)
                events.Add(name);
        }

        var operations = new ZLinkDrainExecutionOperations(
            HasAutoConnect: true,
            HasLocationRuntime: true,
            QuiesceServingChannels: static _ => ValueTask.FromResult(true),
            MarkDraining: static _ => ValueTask.FromResult(true),
            RestoreServing: static _ => ValueTask.FromResult(true),
            SealApplicationAdmissions: static (_, _) => { },
            SealRelocatedAdmissions: static _ => { },
            PublishDrainingToPeers: static () => { },
            WaitForAcceptedOperations: static () => Task.CompletedTask,
            WaitForAcceptedActorHandoffs: static _ => Task.CompletedTask,
            DrainSpots: static (_, _, _, _) =>
                ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        0,
                        null,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                ),
            DrainRelocationWorkloads: static _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        Completed: true,
                        TerminalReason: null,
                        CommittedUnitCount: 0,
                        SourceTerminalized: true,
                        CommitKnowledge: ZLinkRelocationCommitKnowledge.NotCommitted
                    )
                ),
            DrainStreamSessions: static (_, _) => ValueTask.FromResult(true),
            FreezeOwnerWrites: _ =>
            {
                Record("freeze-owner-writes");
                return ValueTask.CompletedTask;
            },
            CleanupOwner: _ =>
            {
                Record("cleanup-owner");
                return ValueTask.CompletedTask;
            },
            GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
            StopRuntime: (_, _, _) =>
            {
                Record("stop-runtime");
                return ValueTask.CompletedTask;
            },
            ForceStopRuntime: _ =>
            {
                Record("force-stop-runtime");
                return ValueTask.CompletedTask;
            },
            StopAutoConnect: _ =>
            {
                Record("stop-auto-connect");
                return ValueTask.CompletedTask;
            },
            StopLocation: _ =>
            {
                Record("stop-location");
                retiredDuringStopLocation = telemetrySubmission.Current.Retired;
                return ValueTask.CompletedTask;
            }
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            failures,
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) },
            stopMeshMonitoring: () =>
            {
                Record("stop-mesh-monitoring");
                return Task.CompletedTask;
            }
        );
        using var drain = new ZLinkDrainCoordinator(
            admission,
            executor,
            telemetrySubmission: telemetrySubmission
        );
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            failures,
            drain,
            hostLifecycle,
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            async _ =>
            {
                publishEntered.TrySetResult();
                return await releasePublish.Task.ConfigureAwait(false);
            },
            static (_, _) => throw new NotSupportedException(),
            logger: logger,
            telemetrySubmission: telemetrySubmission
        );
        runtime.MarkServing();
        Assert.False(telemetrySubmission.Current.Retired);

        var relocateTask = runtime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                }
            )
            .AsTask();
        await publishEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var shutdownTask = runtime.ShutdownAsync(TimeSpan.FromSeconds(5)).AsTask();
        Assert.Equal(ZLinkFrameworkRuntimeState.Draining, runtime.Status.State);
        var shutdownDeadline = runtime.Status.Deadline;
        Assert.NotNull(shutdownDeadline);

        var observerReady = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var observationCancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var observerTask = Task.Run(async () =>
        {
            await foreach (
                var observed in runtime
                    .ObserveAsync(observationCancellation.Token)
                    .ConfigureAwait(false)
            )
            {
                observerReady.TrySetResult();
                lock (observedStatuses)
                    observedStatuses.Add(observed.Status);
                if (observed.Status.State == ZLinkFrameworkRuntimeState.Stopped)
                    break;
            }
        });
        await observerReady.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var rollbackFailure = new ZLinkRetiringPublicationRollbackException([
            new InvalidOperationException("descriptor rollback failed"),
        ]);
        releasePublish.TrySetException(rollbackFailure);

        await stoppedEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(retiredDuringStopLocation);
        Assert.False(telemetrySubmission.Current.Retired);
        Assert.Equal(0, logger.CountPrefix("zlink.runtime.host.termination_changed"));

        releaseStoppedLog.TrySetResult();
        var relocateResult = await relocateTask;
        var shutdownResult = await shutdownTask;
        await observerTask.WaitAsync(TimeSpan.FromSeconds(5));
        MessageFlowDeliveryTests.WaitForDelivery();

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocateResult.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, relocateResult.Reason);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, shutdownResult.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.TeardownFailed, shutdownResult.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, runtime.Status.State);
        Assert.Null(runtime.Status.Deadline);
        Assert.Equal(
            ZLinkFrameworkRelocationReason.ShutdownRequested,
            runtime.Status.RelocationResult?.Reason
        );
        Assert.Equal(
            ZLinkFrameworkTerminationOutcome.ForceStopped,
            runtime.Status.TerminationResult?.Outcome
        );
        Assert.Equal(
            ZLinkFrameworkTerminationReason.TeardownFailed,
            runtime.Status.TerminationResult?.Reason
        );
        Assert.Equal(
            [
                "stop-mesh-monitoring",
                "stop-auto-connect",
                "force-stop-runtime",
                "cleanup-owner",
                "stop-location",
            ],
            events
        );
        Assert.Equal(1, logger.CountPrefix("zlink.runtime.host.termination_changed"));
        Assert.True(telemetrySubmission.Current.Retired);
        Assert.Same(rollbackFailure, Assert.Single(failures.Failures));
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocating, observedStates);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Relocated, observedStates);
        Assert.DoesNotContain(ZLinkFrameworkRuntimeState.Error, observedStates);
        var drainingIndex = observedStates.IndexOf(ZLinkFrameworkRuntimeState.Draining);
        Assert.True(drainingIndex >= 0);
        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, observedStates[^1]);
        Assert.DoesNotContain(
            ZLinkFrameworkRuntimeState.Serving,
            observedStates.Skip(drainingIndex)
        );
        lock (observedStatuses)
        {
            Assert.Contains(
                observedStatuses,
                status =>
                    status.State == ZLinkFrameworkRuntimeState.Draining
                    && status.Deadline == shutdownDeadline
                    && status.RelocationResult?.Reason
                        == ZLinkFrameworkRelocationReason.ShutdownRequested
                    && status.TerminationResult is null
            );
            Assert.Contains(
                observedStatuses,
                status =>
                    status.State == ZLinkFrameworkRuntimeState.Stopped
                    && status.Deadline is null
                    && status.TerminationResult
                        == new ZLinkFrameworkTerminationResult(
                            ZLinkFrameworkTerminationOutcome.ForceStopped,
                            ZLinkFrameworkTerminationReason.TeardownFailed
                        )
            );
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Late_serving_rollback_after_timeout_force_stops_without_reopening_admissions(
        bool skipTimerCallbacks
    )
    {
        var clock = new ControllableTimeProvider();
        var events = new List<string>();
        var restoreServingCalls = 0;
        var reopenAdmissionCalls = 0;
        var sealAdmissionCalls = 0;
        var restoreEntered = new TaskCompletionSource<CancellationToken>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRestore = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var admission = new ZLinkDrainAdmissionGate();
        var failures = new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter();
        void Record(string name)
        {
            lock (events)
                events.Add(name);
        }

        var operations = new ZLinkDrainExecutionOperations(
            HasAutoConnect: true,
            HasLocationRuntime: true,
            QuiesceServingChannels: static _ => ValueTask.FromResult(true),
            MarkDraining: static _ => ValueTask.FromResult(true),
            RestoreServing: async token =>
            {
                Interlocked.Increment(ref restoreServingCalls);
                restoreEntered.TrySetResult(token);
                return await releaseRestore.Task.ConfigureAwait(false);
            },
            SealApplicationAdmissions: (_, _) => Interlocked.Increment(ref sealAdmissionCalls),
            SealRelocatedAdmissions: static _ => { },
            PublishDrainingToPeers: static () => { },
            WaitForAcceptedOperations: static () => Task.CompletedTask,
            WaitForAcceptedActorHandoffs: static _ => Task.CompletedTask,
            DrainSpots: static (_, _, _, _) =>
                ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        0,
                        null,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                ),
            DrainRelocationWorkloads: static _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        Completed: false,
                        TerminalReason: ZLinkFrameworkRelocationReason.RelocationFailed,
                        CommittedUnitCount: 0,
                        SourceTerminalized: true,
                        CommitKnowledge: ZLinkRelocationCommitKnowledge.NotCommitted
                    )
                ),
            DrainStreamSessions: static (_, _) => ValueTask.FromResult(true),
            FreezeOwnerWrites: _ =>
            {
                Record("freeze-owner-writes");
                return ValueTask.CompletedTask;
            },
            CleanupOwner: _ =>
            {
                Record("cleanup-owner");
                return ValueTask.CompletedTask;
            },
            GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
            StopRuntime: (_, _, _) =>
            {
                Record("stop-runtime");
                return ValueTask.CompletedTask;
            },
            ForceStopRuntime: _ =>
            {
                Record("force-stop-runtime");
                return ValueTask.CompletedTask;
            },
            StopAutoConnect: _ =>
            {
                Record("stop-auto-connect");
                return ValueTask.CompletedTask;
            },
            StopLocation: _ =>
            {
                Record("stop-location");
                return ValueTask.CompletedTask;
            },
            CaptureRelocationFence: static () => new ZLinkRelocationAdmissionFence(1),
            AcquireRelocationRollback: static _ => new ZLinkRelocationRollbackLease(),
            ReopenRelocationAdmissions: (_, _) =>
            {
                Interlocked.Increment(ref reopenAdmissionCalls);
                return true;
            }
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            failures,
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) },
            stopMeshMonitoring: () =>
            {
                Record("stop-mesh-monitoring");
                return Task.CompletedTask;
            },
            timeProvider: clock
        );
        using var telemetrySubmission = new ZLinkTelemetrySubmission();
        var logger = new RecordingMaintenanceLogger();
        using var drain = new ZLinkDrainCoordinator(
            admission,
            executor,
            telemetrySubmission: telemetrySubmission
        );
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            failures,
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException(),
            logger: logger,
            telemetrySubmission: telemetrySubmission
        );
        runtime.MarkServing();
        Assert.False(telemetrySubmission.Current.Retired);

        var relocateTask = runtime
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                }
            )
            .AsTask();
        var restoreToken = await restoreEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        if (skipTimerCallbacks)
        {
            clock.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(2));
            Assert.False(restoreToken.IsCancellationRequested);
        }
        else
        {
            clock.AdvanceMonotonic(TimeSpan.FromSeconds(2));
            Assert.True(restoreToken.IsCancellationRequested);
        }
        releaseRestore.TrySetResult(true);

        var relocateResult = await relocateTask;
        MessageFlowDeliveryTests.WaitForDelivery();

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocateResult.Outcome);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, relocateResult.Reason);
        Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, runtime.Status.State);
        Assert.False(runtime.Status.IsReady);
        Assert.False(runtime.Status.AcceptingWork);
        Assert.Equal(
            ZLinkFrameworkTerminationOutcome.ForceStopped,
            runtime.Status.TerminationResult?.Outcome
        );
        Assert.Equal(
            ZLinkFrameworkTerminationReason.TeardownFailed,
            runtime.Status.TerminationResult?.Reason
        );
        Assert.True(telemetrySubmission.Current.Retired);
        Assert.Equal(1, logger.CountPrefix("zlink.runtime.host.termination_changed"));
        Assert.Equal(1, restoreServingCalls);
        Assert.Equal(0, reopenAdmissionCalls);
        Assert.Equal(1, sealAdmissionCalls);
        Assert.True(admission.IsDraining);
        Assert.Empty(failures.Failures);
        Assert.Equal(
            [
                "stop-mesh-monitoring",
                "stop-auto-connect",
                "force-stop-runtime",
                "cleanup-owner",
                "stop-location",
            ],
            events
        );

        var shutdownResult = await runtime.ShutdownAsync(TimeSpan.FromSeconds(5));
        MessageFlowDeliveryTests.WaitForDelivery();
        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, shutdownResult.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.TeardownFailed, shutdownResult.Reason);
        Assert.Equal(5, events.Count);
        Assert.True(telemetrySubmission.Current.Retired);
        Assert.Equal(1, logger.CountPrefix("zlink.runtime.host.termination_changed"));
    }

    [Theory]
    [InlineData(true, ZLinkFrameworkRelocationReason.StateIncompatible)]
    [InlineData(false, ZLinkFrameworkRelocationReason.RelocationFailed)]
    public async Task Confirmed_relocating_blocked_with_state_incompatible_keeps_reason_on_rollback_success_and_returns_relocation_failed_on_rollback_failure(
        bool rollbackConfirmed,
        ZLinkFrameworkRelocationReason expectedReason
    )
    {
        var clock = new ControllableTimeProvider();
        var admission = new ZLinkDrainAdmissionGate();
        var failures = new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter();
        var operations = new ZLinkDrainExecutionOperations(
            HasAutoConnect: true,
            HasLocationRuntime: true,
            QuiesceServingChannels: static _ => ValueTask.FromResult(true),
            MarkDraining: static _ => ValueTask.FromResult(true),
            RestoreServing: _ => ValueTask.FromResult(rollbackConfirmed),
            SealApplicationAdmissions: static (_, _) => { },
            SealRelocatedAdmissions: static _ => { },
            PublishDrainingToPeers: static () => { },
            WaitForAcceptedOperations: static () => Task.CompletedTask,
            WaitForAcceptedActorHandoffs: static _ => Task.CompletedTask,
            DrainSpots: static (_, _, _, _) =>
                ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        0,
                        null,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                ),
            DrainRelocationWorkloads: static _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        Completed: false,
                        TerminalReason: ZLinkFrameworkRelocationReason.StateIncompatible,
                        CommittedUnitCount: 0,
                        SourceTerminalized: true,
                        CommitKnowledge: ZLinkRelocationCommitKnowledge.NotCommitted
                    )
                ),
            DrainStreamSessions: static (_, _) => ValueTask.FromResult(true),
            FreezeOwnerWrites: static _ => ValueTask.CompletedTask,
            CleanupOwner: static _ => ValueTask.CompletedTask,
            GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
            StopRuntime: static (_, _, _) => ValueTask.CompletedTask,
            ForceStopRuntime: static _ => ValueTask.CompletedTask,
            StopAutoConnect: static _ => ValueTask.CompletedTask,
            StopLocation: static _ => ValueTask.CompletedTask,
            CaptureRelocationFence: static () => new ZLinkRelocationAdmissionFence(1),
            AcquireRelocationRollback: static _ => new ZLinkRelocationRollbackLease(),
            ReopenRelocationAdmissions: static (_, _) => true
        );
        using var executor = new ZLinkFrameworkDrainExecutor(
            failures,
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) },
            stopMeshMonitoring: static () => Task.CompletedTask,
            timeProvider: clock
        );
        using var drain = new ZLinkDrainCoordinator(admission, executor);
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            failures,
            drain,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );
        runtime.MarkServing();

        var relocateResult = await runtime.RelocateAsync(
            new ZLinkFrameworkRelocationOptions
            {
                Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
            }
        );
        MessageFlowDeliveryTests.WaitForDelivery();

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Blocked, relocateResult.Outcome);
        Assert.Equal(expectedReason, relocateResult.Reason);
        if (rollbackConfirmed)
        {
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, runtime.Status.State);
            Assert.Null(runtime.Status.TerminationResult);
        }
        else
        {
            Assert.Equal(ZLinkFrameworkRuntimeState.Stopped, runtime.Status.State);
            Assert.Equal(
                ZLinkFrameworkTerminationOutcome.ForceStopped,
                runtime.Status.TerminationResult?.Outcome
            );
            Assert.Equal(
                ZLinkFrameworkTerminationReason.TeardownFailed,
                runtime.Status.TerminationResult?.Reason
            );
        }
    }

    private sealed class RecordingMaintenanceLogger
        : Microsoft.Extensions.Logging.ILogger<ZLinkFrameworkMaintenanceRuntime>
    {
        private readonly List<string> _messages = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel,
            Microsoft.Extensions.Logging.EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            var message = formatter(state, exception);
            lock (_messages)
                _messages.Add(message);
        }

        internal int CountPrefix(string prefix)
        {
            lock (_messages)
                return _messages.Count(message =>
                    message.StartsWith(prefix, StringComparison.Ordinal)
                );
        }
    }

    private static ZLinkDrainExecutionOperations CreateRelocationTestOperations(
        Func<
            ZLinkRelocationWorkloadDrainControl,
            ValueTask<ZLinkRelocationWorkloadDrainResult>
        > drainWorkloads,
        Action onRestoreServing,
        Action onReopenAdmissions
    ) =>
        new(
            HasAutoConnect: false,
            HasLocationRuntime: false,
            QuiesceServingChannels: static _ => ValueTask.FromResult(true),
            MarkDraining: static _ => ValueTask.FromResult(true),
            RestoreServing: _ =>
            {
                onRestoreServing();
                return ValueTask.FromResult(true);
            },
            SealApplicationAdmissions: static (_, _) => { },
            SealRelocatedAdmissions: static _ => { },
            PublishDrainingToPeers: static () => { },
            WaitForAcceptedOperations: static () => Task.CompletedTask,
            WaitForAcceptedActorHandoffs: static _ => Task.CompletedTask,
            DrainSpots: static (_, _, _, _) =>
                ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        0,
                        null,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                ),
            DrainRelocationWorkloads: drainWorkloads,
            DrainStreamSessions: static (_, _) => ValueTask.FromResult(true),
            FreezeOwnerWrites: static _ => ValueTask.CompletedTask,
            CleanupOwner: static _ => ValueTask.CompletedTask,
            GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
            StopRuntime: static (_, _, _) => ValueTask.CompletedTask,
            ForceStopRuntime: static _ => ValueTask.CompletedTask,
            StopAutoConnect: static _ => ValueTask.CompletedTask,
            StopLocation: static _ => ValueTask.CompletedTask,
            CaptureRelocationFence: static () => new ZLinkRelocationAdmissionFence(1),
            AcquireRelocationRollback: static _ => new ZLinkRelocationRollbackLease(),
            ReopenRelocationAdmissions: (_, _) =>
            {
                onReopenAdmissions();
                return true;
            }
        );
}
