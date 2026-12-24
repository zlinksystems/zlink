using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// The idle Close of an Instance Spot (Spot model §6.2) is decided once, in the turn that seals
/// the Spot: queued work, started work and a recent completion each keep the Spot open.
/// </summary>
public sealed class SpotIdleCloseBoundaryTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task Work_accepted_before_the_seal_keeps_the_spot_open()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateExecutor(errorSink);
        var turn = Signal();
        var accepted = Signal();
        var sealing = executor.PostLifecycleOperation(
            async (_, _) =>
            {
                turn.TrySetResult();
                await accepted.Task;
                return await executor.TryBeginCloseBoundaryAsync(TimeSpan.Zero);
            }
        )!;
        await turn.Task.WaitAsync(Wait);
        Assert.Equal(
            ZLinkAcceptedWorkAdmission.Accepted,
            executor.QueueAccepted(
                new byte[] { 1 },
                static (_, _) => ValueTask.CompletedTask,
                static () => { },
                out var message
            )
        );
        accepted.TrySetResult();

        Assert.False(await sealing.WaitAsync(Wait));
        await message.WaitAsync(Wait);
        Assert.False(executor.HasClosingSeal);
    }

    [Fact]
    public async Task Started_work_that_yielded_its_turn_keeps_the_spot_open()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateExecutor(errorSink);
        var started = Signal();
        var release = Signal();
        executor.QueueAccepted(
            new byte[] { 1 },
            async (_, ct) =>
            {
                started.TrySetResult();
                await ZLinkSerialTurn.Current!.YieldFrameworkCallAsync(
                    _ => new ValueTask(release.Task),
                    ct
                );
            },
            static () => { },
            out var message
        );
        await started.Task.WaitAsync(Wait);

        Assert.False(await SealIdleAsync(executor, TimeSpan.Zero));
        release.TrySetResult();
        await message.WaitAsync(Wait);
        Assert.False(executor.HasClosingSeal);
    }

    [Fact]
    public async Task The_spot_is_sealed_only_after_the_idle_time_since_its_last_work()
    {
        using var errorSink = new ZLinkRuntimeErrorSink();
        await using var executor = CreateExecutor(errorSink);
        await executor
            .ExecuteAsync(static (_, _, _) => ValueTask.CompletedTask, 0, CancellationToken.None)
            .AsTask()
            .WaitAsync(Wait);

        Assert.False(await SealIdleAsync(executor, TimeSpan.FromHours(1)));
        Assert.False(executor.HasClosingSeal);

        Assert.True(await SealIdleAsync(executor, TimeSpan.Zero));
        Assert.True(executor.HasClosingSeal);
        executor.AbortCloseBoundary();
    }

    private static Task<bool> SealIdleAsync(ZLinkSpotSerialExecutor executor, TimeSpan idleFor) =>
        executor
            .PostLifecycleOperation((_, _) => executor.TryBeginCloseBoundaryAsync(idleFor))!
            .WaitAsync(Wait);

    private static ZLinkSpotSerialExecutor CreateExecutor(IZLinkRuntimeFailureReporter errorSink) =>
        new(
            null!,
            static () => false,
            CancellationToken.None,
            errorSink,
            executionMode: ZLinkUserSpotExecutionMode.SpotWide
        );

    private static TaskCompletionSource Signal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);
}
