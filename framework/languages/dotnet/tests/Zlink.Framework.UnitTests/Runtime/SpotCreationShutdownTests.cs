using System.Diagnostics;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    public sealed class SpotCreationShutdownTests(Xunit.Abstractions.ITestOutputHelper output)
        : IAsyncLifetime
    {
        private readonly EntrySpotActorDispatchTests _fixture = new(output);

        public Task InitializeAsync() => _fixture.InitializeAsync();

        public Task DisposeAsync() => _fixture.DisposeAsync();

        private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

        [Fact]
        public async Task StopAsync_ClosesUserSpotWithTheHostDeadline()
        {
            var (runtime, _) = await _fixture.CreateStartedRuntimeAsync(
                new CapturingSpotNode(),
                userSpotType: typeof(ShutdownDeadlineSpot),
                includeActorFactory: false,
                defaultRequestTimeout: TimeSpan.FromTicks(1),
                includeEntrySpotActivation: false
            );
            Exception? stopError;
            ShutdownDeadlineSpot spot;
            DateTimeOffset deadline;
            try
            {
                var created = await runtime.CreateAsync<ShutdownDeadlineSpot>();
                Assert.Equal(ZLinkSpotCreateState.Created, created.State);
                var activation = Assert.Single(runtime.GetSpotNodeRuntime("entry").Catalog.Spots);
                spot = Assert.IsType<ShutdownDeadlineSpot>(activation.Spot);
                Assert.Equal(TimeSpan.FromTicks(1), activation.DefaultRequestTimeout);
            }
            finally
            {
                deadline = DateTimeOffset.UtcNow + TestTimeout;
                stopError = await Record.ExceptionAsync(() =>
                    runtime
                        .StopAsync(
                            deadline,
                            Stopwatch.GetElapsedTime(0) + TestTimeout,
                            CancellationToken.None
                        )
                        .AsTask()
                        .WaitAsync(TestTimeout)
                );
            }

            Assert.True(
                spot.ClosingCalls.Count == 1,
                $"Expected one closing callback, observed {spot.ClosingCalls.Count}. Stop error: {stopError}"
            );
            var (closing, cleanupCancelled) = Assert.Single(spot.ClosingCalls);
            Assert.Equal(ZLinkSpotCloseReason.HostShutdown, closing.Reason);
            Assert.Equal(deadline, closing.Deadline);
            Assert.False(cleanupCancelled);
            Assert.Null(stopError);
        }

        private sealed class ShutdownDeadlineSpot(IZLinkSpotContext context) : IZLinkSpot
        {
            public IZLinkSpotContext Context { get; } = context;

            internal List<(ZLinkSpotClosingContext, bool)> ClosingCalls { get; } = [];

            public ValueTask OnClosingAsync(
                ZLinkSpotClosingContext closing,
                CancellationToken cleanupCancellationToken
            )
            {
                ClosingCalls.Add((closing, cleanupCancellationToken.IsCancellationRequested));
                return ValueTask.CompletedTask;
            }
        }

        [Fact]
        public async Task StopAsync_ClosesPublishedSpotWhenItsPreparationEndsDuringShutdown()
        {
            var preparation = new BlockingSpotCreateProbe();
            var closeClaimed = new TaskCompletionSource<ZLinkSpotActivation>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var submitClose = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var dispatchAttached = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var queueClosed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var drainQueue = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var native = new CapturingSpot
            {
                DispatchAttached = () =>
                {
                    preparation.Started.Task.WaitAsync(TestTimeout).GetAwaiter().GetResult();
                    dispatchAttached.TrySetResult();
                },
            };
            var node = new CapturingSpotNode { CreatedSpotFactory = () => native };
            var (runtime, _) = await _fixture.CreateStartedRuntimeAsync(
                node,
                userSpotType: typeof(GatedPreparationSpot),
                blockingCreateProbe: preparation,
                messageFlowMode: ZLinkDiagnosticsLevel.Normal
            );
            var catalog = runtime.GetSpotNodeRuntime("entry").Catalog;
            catalog.BeforeShutdownCloseForTest = activation =>
            {
                closeClaimed.TrySetResult(activation);
                return new ValueTask(submitClose.Task);
            };

            Task? stop = null;
            try
            {
                // Start at the catalog so the test can observe the creation owner's
                // terminal after the runtime has sealed caller admission.
                var create = catalog
                    .CreateAsync(
                        typeof(GatedPreparationSpot),
                        ZLinkMessage.Empty,
                        CancellationToken.None
                    )
                    .AsTask();
                await dispatchAttached.Task.WaitAsync(TestTimeout);
                Assert.Equal(1, catalog.ActiveSpotCount);

                stop = runtime.StopAsync(CancellationToken.None).AsTask();
                var activation = await closeClaimed.Task.WaitAsync(TestTimeout);
                var spot = Assert.IsType<GatedPreparationSpot>(activation.Spot);
                Assert.True(activation.StopToken.IsCancellationRequested);

                // If creation rolls back, hold the queue drain after admission
                // closes and keep the executor's state lane alive for the close submission.
                var gate = activation._serial.ActorIngressOwner!;
                gate.GateOperation = operation =>
                {
                    if (
                        operation != ZLinkSerialGateOperation.Release
                        || !activation.IsDisposed
                        || gate.TryPostNext(static _ => ValueTask.CompletedTask, out _)
                    )
                        return;
                    gate.GateOperation = null;
                    queueClosed.TrySetResult();
                    drainQueue.Task.WaitAsync(TestTimeout).GetAwaiter().GetResult();
                };
                preparation.Release.TrySetResult();
                var firstTerminal = await Task.WhenAny(create, queueClosed.Task)
                    .WaitAsync(TestTimeout);
                gate.GateOperation = null;
                submitClose.TrySetResult();
                if (firstTerminal == queueClosed.Task)
                {
                    using var deadline = new CancellationTokenSource(TestTimeout);
                    while (await catalog.CloseTransactionCountAsync() != 0)
                        await Task.Delay(1, deadline.Token);
                }
                drainQueue.TrySetResult();

                await stop.WaitAsync(TestTimeout);
                Assert.Equal(ZLinkSpotCreateState.Created, (await create).State);
                Assert.Equal(
                    ZLinkSpotCloseReason.HostShutdown,
                    await spot.Closed.Task.WaitAsync(TestTimeout)
                );
                Assert.Equal(1, native.DisposeCount);
            }
            finally
            {
                preparation.Release.TrySetResult();
                submitClose.TrySetResult();
                drainQueue.TrySetResult();
                await (stop ?? runtime.StopAsync(CancellationToken.None).AsTask()).WaitAsync(
                    TestTimeout
                );
            }
        }

        [Fact]
        public async Task StopAsync_PreservesSuccessfulAsynchronousClosing()
        {
            var (runtime, _) = await _fixture.CreateStartedRuntimeAsync(
                new CapturingSpotNode(),
                entrySpotType: typeof(AsyncClosingEntrySpot),
                includeActorFactory: false,
                messageFlowMode: ZLinkDiagnosticsLevel.Normal
            );
            var spot = Assert.IsType<AsyncClosingEntrySpot>(
                runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!.EntrySpot
            );
            var stop = runtime
                .StopAsync(
                    DateTimeOffset.UtcNow + TestTimeout,
                    Stopwatch.GetElapsedTime(0) + TestTimeout,
                    CancellationToken.None
                )
                .AsTask();
            try
            {
                var turn = await spot.Entered.Task.WaitAsync(TestTimeout);
                using var observation = new CancellationTokenSource(TestTimeout);
                while (turn.OwnerTask is null)
                    await Task.Delay(1, observation.Token);
                Assert.False(turn.OwnerTask.IsCompleted);
                Assert.True(runtime.ShutdownToken.IsCancellationRequested);
            }
            finally
            {
                spot.Release.TrySetResult();
                await stop.WaitAsync(TestTimeout);
            }
        }

        private sealed class AsyncClosingEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot
        {
            public IZLinkEntrySpotContext Context { get; } = context;

            internal TaskCompletionSource<ZLinkSerialTurn> Entered { get; } =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

            internal TaskCompletionSource Release { get; } =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

            public async ValueTask OnClosingAsync(
                ZLinkSpotClosingContext closing,
                CancellationToken cleanupCancellationToken
            )
            {
                Entered.SetResult(ZLinkSerialTurn.Current!);
                await Release.Task.WaitAsync(cleanupCancellationToken);
            }
        }

        private sealed class GatedPreparationSpot(
            IZLinkSpotContext context,
            BlockingSpotCreateProbe preparation
        ) : IZLinkSpot
        {
            public IZLinkSpotContext Context { get; } = context;

            internal TaskCompletionSource<ZLinkSpotCloseReason> Closed { get; } =
                new(TaskCreationOptions.RunContinuationsAsynchronously);

            public ValueTask<ZLinkSpotCreateResponse> OnCreateAsync(
                ZLinkMessage request,
                CancellationToken cancellationToken
            )
            {
                var gate = ZLinkSerialTurn.Current!.ExecutionGate!;
                gate.GateOperation = operation =>
                {
                    if (operation != ZLinkSerialGateOperation.Release)
                        return;
                    gate.GateOperation = null;
                    preparation.Started.TrySetResult();
                    preparation.Release.Task.WaitAsync(TestTimeout).GetAwaiter().GetResult();
                };
                return new(ZLinkSpotCreateResponse.Accept());
            }

            public ValueTask OnClosingAsync(
                ZLinkSpotClosingContext closing,
                CancellationToken cleanupCancellationToken
            )
            {
                Closed.SetResult(closing.Reason);
                return ValueTask.CompletedTask;
            }
        }
    }
}
