using System.Globalization;
using System.Text.Json;
using Xunit;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Streams;

namespace ZLink.Framework.Perf.Tests;

public sealed class HarnessContractTests
{
    private static RoleConfig Config(double seconds = .05) =>
        new(
            "test",
            "session-echo-only/1024/test",
            new string('a', 64),
            "client",
            0,
            "session-echo-only",
            null,
            null,
            null,
            [],
            null,
            "",
            "",
            false,
            "None",
            null,
            [],
            [],
            "Immediate",
            TestWorkload.Create(seconds, seconds, connections: 1, logicalStreams: null),
            []
        );

    private static PerfTriggerRequest Trigger(Measurement measurement, string phase, string seq) =>
        new()
        {
            runId = measurement.Config.runId,
            cellId = measurement.Config.cellId,
            phase = phase,
            resetSeq = seq,
        };

    private static ResetRequest Reset(Measurement measurement, string seq = "1") =>
        new()
        {
            runId = measurement.Config.runId,
            cellId = measurement.Config.cellId,
            resetSeq = seq,
        };

    [Fact]
    public void RunnerWorkloadConfigReadsDrainDeadlineWithoutLegacyTimeouts()
    {
        var workload = PerfJson.Read<Workload>(
            """
            {"payloadSize":1024,"durationSeconds":2,"warmupSeconds":1,"connections":null,
             "logicalStreams":10,"clientCount":1,"connectConcurrency":null,"drainTimeoutMs":30000,
             "setupTimeoutMs":30000,"adminTimeoutMs":5000,"socketSendTimeoutMs":33000}
            """
        );
        var worker = PerfJson.Read<WorkerConfig>(
            """
            {"algorithm":"xorshift32-v1","taskMillis":5,"minThreads":8,"maxThreads":8,"idleTimeoutMs":60000}
            """
        );

        Assert.Equal(30_000, workload.drainTimeoutMs);
        Assert.Equal(60_000, worker.idleTimeoutMs);
    }

    [Fact]
    public async Task RequestStreamsSubmitWithoutWaitingForRepliesAndDrainBeforePhaseCompletes()
    {
        var config = Config(.02) with
        {
            workload = TestWorkload.Create(.02, .02, drainTimeoutMs: 70, setupTimeoutMs: 90),
        };
        using var measurement = new Measurement(config, true);
        var twoPending = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var issued = 0;

        Task Operation(int stream)
        {
            if (!measurement.BeginOperation(out var started))
                return Task.CompletedTask;
            if (Interlocked.Increment(ref issued) <= 2)
            {
                if (Volatile.Read(ref issued) == 2)
                    twoPending.TrySetResult();
                _ = CompleteAfterReplyAsync(started);
            }
            else
                measurement.CompleteOperation(started);
            return Task.CompletedTask;

            async Task CompleteAfterReplyAsync(long operationStarted)
            {
                await release.Task;
                measurement.CompleteOperation(operationStarted);
            }
        }

        Assert.True(
            measurement
                .Start(
                    Trigger(measurement, "warmup", "0"),
                    () => ServerDrivenStreams.RunRequestsAsync(measurement, 1, Operation)
                )
                .accepted
        );
        await twoPending.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(measurement.PhaseTask.IsCompleted);
        release.TrySetResult();
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.True(issued >= 2);
    }

    [Fact]
    public async Task RequestStreamsWaitForAdmissionBeforeStartingNextCall()
    {
        var config = Config(.15) with
        {
            workload = TestWorkload.Create(.15, .15, drainTimeoutMs: 70, setupTimeoutMs: 90),
        };
        using var measurement = new Measurement(config, true);
        var admission = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var issued = 0;

        Task Operation(int stream)
        {
            if (!measurement.BeginOperation(out var started))
                return Task.CompletedTask;
            var call = Interlocked.Increment(ref issued);
            if (call == 1)
                firstStarted.TrySetResult();
            measurement.CompleteOperation(started);
            return call == 1 ? admission.Task : Task.CompletedTask;
        }

        Assert.True(
            measurement
                .Start(
                    Trigger(measurement, "warmup", "0"),
                    () => ServerDrivenStreams.RunRequestsAsync(measurement, 1, Operation)
                )
                .accepted
        );
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await Task.Delay(20);
        Assert.Equal(1, Volatile.Read(ref issued));
        admission.TrySetResult();
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task ComparisonSendUsesEachStreamWhileAdmissionsArePending()
    {
        var config = Config(.5) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            mode = "send",
            channelName = "channel",
            workload = TestWorkload.Create(.5, .5, connections: null, logicalStreams: 2),
        };
        using var measurement = new Measurement(config, true);
        var admissions = new[] { new TaskCompletionSource(), new TaskCompletionSource() };
        var issued = new[] { new TaskCompletionSource(), new TaskCompletionSource() };
        var client = new FakeRouteClient(
            _ => throw new NotSupportedException(),
            request =>
            {
                if (measurement.Phase == "setup")
                    return ValueTask.CompletedTask;
                issued[request.clientId].TrySetResult();
                return new ValueTask(admissions[request.clientId].Task);
            }
        );
        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(readiness.Ready);

        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        try
        {
            await Task.WhenAll(issued.Select(signal => signal.Task))
                .WaitAsync(TimeSpan.FromSeconds(2));
        }
        finally
        {
            foreach (var admission in admissions)
                admission.TrySetResult();
        }

        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Theory]
    [InlineData("send")]
    [InlineData("request")]
    public async Task ComparisonStreamsSubmitOnEveryStreamWhenCompletedImmediately(string mode)
    {
        const int streams = 1_000;
        var counts = new long[streams];
        var config = Config(.5) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            mode = mode,
            channelName = "channel",
            workload = TestWorkload.Create(.5, .5, connections: null, logicalStreams: streams),
        };
        using var measurement = new Measurement(config, true);
        var client = new FakeRouteClient(
            request =>
            {
                if (measurement.Phase != "setup")
                    Interlocked.Increment(ref counts[request.clientId]);
                return new(
                    ValueTask.CompletedTask,
                    ValueTask.FromResult(PayloadPattern.Reply(request, 1))
                );
            },
            request =>
            {
                if (measurement.Phase != "setup")
                    Interlocked.Increment(ref counts[request.clientId]);
                return ValueTask.CompletedTask;
            }
        );
        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(readiness.Ready);

        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(5));

        var zeroStreams = counts.Count(count => count == 0);
        Assert.True(zeroStreams == 0, $"{zeroStreams} of {streams} streams never submitted");
    }

    [Fact]
    public async Task ComparisonRequestAdvancesAtAdmissionWithoutWaitingForReply()
    {
        var config = Config(.5) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            channelName = "channel",
            workload = TestWorkload.Create(.5, .5, connections: null, logicalStreams: 1),
        };
        using var measurement = new Measurement(config, true);
        var firstIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var outstanding = 0;
        var peak = 0;
        var issued = 0;
        var client = new FakeRouteClient(request =>
        {
            var reply = PayloadPattern.Reply(request, 1);
            if (measurement.Phase == "setup")
                return new(ValueTask.CompletedTask, ValueTask.FromResult(reply));
            var depth = Interlocked.Increment(ref outstanding);
            for (var seen = Volatile.Read(ref peak); depth > seen; seen = Volatile.Read(ref peak))
            {
                if (Interlocked.CompareExchange(ref peak, depth, seen) == seen)
                    break;
            }
            var count = Interlocked.Increment(ref issued);
            if (count == 1)
                firstIssued.TrySetResult();
            else if (count == 2)
                secondIssued.TrySetResult();
            return new(ValueTask.CompletedTask, new ValueTask<PerfEchoReply>(WaitReplyAsync(reply)));
        });

        async Task<PerfEchoReply> WaitReplyAsync(PerfEchoReply reply)
        {
            await release.Task.ConfigureAwait(false);
            Interlocked.Decrement(ref outstanding);
            return reply;
        }

        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(readiness.Ready);

        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        await firstIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var advanced =
            await Task.WhenAny(secondIssued.Task, Task.Delay(5_000)) == secondIssued.Task;
        try
        {
            Assert.True(
                advanced,
                "Comparison request waited for the reply instead of advancing at admission."
            );
            Assert.True(Volatile.Read(ref peak) >= 2);
        }
        finally
        {
            release.TrySetResult();
            await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task ComparisonRequestWaitsForAdmissionBeforeStartingNextCall()
    {
        var config = Config(.5) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            channelName = "channel",
            workload = TestWorkload.Create(.5, .5, connections: null, logicalStreams: 1),
        };
        using var measurement = new Measurement(config, true);
        var admission = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var issued = 0;
        var client = new FakeRouteClient(request =>
        {
            var reply = PayloadPattern.Reply(request, 1);
            if (measurement.Phase == "setup")
                return new(ValueTask.CompletedTask, ValueTask.FromResult(reply));
            var call = Interlocked.Increment(ref issued);
            if (call == 1)
            {
                firstIssued.TrySetResult();
                return new(new ValueTask(admission.Task), ValueTask.FromResult(reply));
            }
            if (call == 2)
                secondIssued.TrySetResult();
            return new(ValueTask.CompletedTask, ValueTask.FromResult(reply));
        });
        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(readiness.Ready);

        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        await firstIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var advancedBeforeAdmission =
            await Task.WhenAny(secondIssued.Task, Task.Delay(50)) == secondIssued.Task;
        try
        {
            Assert.False(advancedBeforeAdmission);
            Assert.Equal(1, Volatile.Read(ref issued));
        }
        finally
        {
            admission.TrySetResult();
            await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task ComparisonRequestAdmissionAndReplyFailuresCountOnce()
    {
        var config = Config(.05) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            channelName = "channel",
            workload = TestWorkload.Create(.05, .05, connections: null, logicalStreams: 1),
        };
        using var measurement = new Measurement(config, true);
        var unobserved = 0;
        EventHandler<UnobservedTaskExceptionEventArgs> handler = (_, args) =>
        {
            Interlocked.Increment(ref unobserved);
            args.SetObserved();
        };
        TaskScheduler.UnobservedTaskException += handler;
        var once = 0;
        try
        {
            var client = new FakeRouteClient(request =>
            {
                if (measurement.Phase == "setup")
                    return new(
                        ValueTask.CompletedTask,
                        ValueTask.FromResult(PayloadPattern.Reply(request, 1))
                    );
                if (Interlocked.CompareExchange(ref once, 1, 0) != 0)
                    return new(
                        ValueTask.CompletedTask,
                        ValueTask.FromResult(PayloadPattern.Reply(request, 2))
                    );
                var admission = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var reply = new TaskCompletionSource<PerfEchoReply>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                admission.SetException(new InvalidOperationException("admission failed"));
                reply.SetException(new InvalidOperationException("reply failed"));
                return new(new ValueTask(admission.Task), new ValueTask<PerfEchoReply>(reply.Task));
            });
            var readiness = new ObjectsReadiness(false, "");
            var scenario = new ChannelEchoOnlyScenario(
                client,
                measurement,
                null!,
                new FakeClientServerRuntime(),
                readiness
            );
            await scenario.PrepareAsync(CancellationToken.None);
            Assert.True(readiness.Ready);

            Assert.True(
                measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted
            );
            await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
            var snapshot = measurement.Snapshot(null);
            Assert.Equal("1", snapshot.metrics["messages.sent"]);
            Assert.Equal("1", snapshot.metrics["messages.failed"]);
            Assert.Equal("0", snapshot.metrics["messages.completed"]);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.Equal(0, Volatile.Read(ref unobserved));
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= handler;
        }
    }

    [Fact]
    public async Task ComparisonRequestWarmupWaitsForPendingReply()
    {
        var config = Config(.03) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            channelName = "channel",
            workload = TestWorkload.Create(.03, .03, connections: null, logicalStreams: 1),
        };
        using var measurement = new Measurement(config, true);
        var issued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<PerfEchoReply>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var once = 0;
        PerfEchoReply? withheld = null;
        var client = new FakeRouteClient(request =>
        {
            var reply = PayloadPattern.Reply(request, 1);
            if (measurement.Phase == "setup")
                return new(ValueTask.CompletedTask, ValueTask.FromResult(reply));
            if (Interlocked.CompareExchange(ref once, 1, 0) != 0)
                return new(ValueTask.CompletedTask, ValueTask.FromResult(reply));
            withheld = reply;
            issued.TrySetResult();
            return new(ValueTask.CompletedTask, new ValueTask<PerfEchoReply>(release.Task));
        });
        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(readiness.Ready);

        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        await issued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var finishedEarly =
            await Task.WhenAny(measurement.PhaseTask, Task.Delay(80)) == measurement.PhaseTask;
        try
        {
            Assert.False(finishedEarly);
            Assert.False(measurement.PhaseTask.IsCompleted);
        }
        finally
        {
            release.TrySetResult(withheld!);
            await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task ChannelEchoOnlyScenarioValidatesOutOfOrderRepliesAndRejectsMismatch()
    {
        var config = Config(1) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            channelName = "channel",
            workload = TestWorkload.Create(1, 1, connections: null, logicalStreams: 1),
        };
        using var measurement = new Measurement(config, true);
        var firstIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thirdIssued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reply1 = new TaskCompletionSource<PerfEchoReply>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reply2 = new TaskCompletionSource<PerfEchoReply>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reply3 = new TaskCompletionSource<PerfEchoReply>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var pauseAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        PerfEchoReply? expected1 = null,
            expected2 = null,
            expected3 = null;
        var calls = 0;
        var client = new FakeRouteClient(request =>
        {
            var call = Interlocked.Increment(ref calls);
            var snapshot = PayloadPattern.Reply(request, call);
            if (call == 1)
                return new(ValueTask.CompletedTask, ValueTask.FromResult(snapshot));
            if (call == 2)
            {
                expected1 = snapshot;
                firstIssued.TrySetResult();
                return new(ValueTask.CompletedTask, new ValueTask<PerfEchoReply>(reply1.Task));
            }
            if (call == 3)
            {
                expected2 = snapshot;
                secondIssued.TrySetResult();
                return new(ValueTask.CompletedTask, new ValueTask<PerfEchoReply>(reply2.Task));
            }
            if (call == 4)
            {
                expected3 = snapshot;
                thirdIssued.TrySetResult();
                return new(
                    new ValueTask(pauseAdmission.Task),
                    new ValueTask<PerfEchoReply>(reply3.Task)
                );
            }
            return new(ValueTask.CompletedTask, ValueTask.FromResult(snapshot));
        });
        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(readiness.Ready);

        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        await firstIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var advanced =
            await Task.WhenAny(secondIssued.Task, Task.Delay(5_000)) == secondIssued.Task;
        try
        {
            Assert.True(
                advanced,
                "ChannelEchoOnlyScenario waited for reply 1 before issuing request 2."
            );
            await thirdIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
            // Complete reply 2 before reply 1 while the reused request DTO is already at sequence 3.
            reply2.TrySetResult(expected2!);
            reply1.TrySetResult(expected1!);
            reply3.TrySetResult(expected3! with { sequence = "999" });
            var remainingMs =
                Math.Max(
                    0L,
                    (measurement.EndTicks - PerfClock.Now) / PerfClock.NanosecondsPerMillisecond
                ) + 10;
            await Task.Delay(TimeSpan.FromMilliseconds(remainingMs));
        }
        finally
        {
            var fallback = expected1 ?? new PerfEchoReply
            {
                runId = config.runId,
                cellId = config.cellId,
                resetSeq = "0",
                phase = "warmup",
                clientId = 0,
                sequence = "1",
                correlationId = "",
                receivedTicks = "0",
                clockDomainId = PerfClock.Domain,
                payload = measurement.Pattern.Base64,
            };
            reply1.TrySetResult(fallback);
            reply2.TrySetResult(expected2 ?? fallback);
            reply3.TrySetResult(expected3 ?? fallback);
            pauseAdmission.TrySetResult();
            await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        }

        var snapshot = measurement.Snapshot(null);
        Assert.Equal("3", snapshot.metrics["messages.sent"]);
        Assert.Equal("2", snapshot.metrics["messages.completed"]);
        Assert.Equal("1", snapshot.metrics["messages.failed"]);
        var harnessErrors = Assert.IsType<Dictionary<string, string>>(
            snapshot.metrics["errors.harness"]
        );
        Assert.Equal("1", harnessErrors["IdentityMismatch"]);
    }

    private sealed class FakeClientServerRuntime : IZLinkClientServerRuntime
    {
        public ZLinkClientServerStatus GetStatus(string channelName) =>
            new(
                channelName,
                ZLinkClientServerRole.Client,
                ZLinkTopologyState.Ready,
                true,
                1,
                [],
                1,
                DateTimeOffset.UtcNow
            );

        public IAsyncEnumerable<ZLinkObservedStatus<ZLinkClientServerStatus>> ObserveAsync(
            string channelName,
            CancellationToken cancellationToken = default
        ) => throw new NotSupportedException();
    }

    private sealed class FakeRouteClient(
        Func<PerfEchoRequest, ZLinkRequest<PerfEchoReply>> send,
        Func<PerfEchoRequest, ValueTask>? sendMessage = null,
        Action<TimeSpan, PerfEchoRequest>? onRequestTimeout = null
    ) : IZLinkRouteClient
    {
        public IZLinkSendCall SendToNode<TMessage>(
            string meshName,
            Systems.Zlink.RoutingId targetNodeRid,
            TMessage message
        ) => throw new NotSupportedException();

        public IZLinkRequestCall RequestToNode<TRequest>(
            string meshName,
            Systems.Zlink.RoutingId targetNodeRid,
            TRequest request
        ) => throw new NotSupportedException();

        public IZLinkSendCall SendToChannel<TMessage>(string channelName, TMessage message) =>
            new FakeRouteSendCall(() =>
                (sendMessage ?? (_ => throw new NotSupportedException()))(
                    (PerfEchoRequest)(object)message!
                )
            );

        public IZLinkRequestCall RequestToChannel<TRequest>(string channelName, TRequest request)
        {
            var typed = (PerfEchoRequest)(object)request!;
            return new FakeRouteRequestCall(
                () => send(typed),
                onRequestTimeout is null ? null : timeout => onRequestTimeout(timeout, typed)
            );
        }
    }

    private sealed class FakeRouteSendCall(Func<ValueTask> send) : IZLinkSendCall
    {
        public IZLinkSendCall Metadata(string key, string value) => this;

        public IZLinkSendCall Metadata(ZLinkMessageMetadata metadata) => this;

        public ValueTask Async() => send();
    }

    private sealed class FakeRouteRequestCall(
        Func<ZLinkRequest<PerfEchoReply>> send,
        Action<TimeSpan>? onTimeout = null
    ) : IZLinkRequestCall
    {
        public IZLinkRequestCall Metadata(string key, string value) => this;

        public IZLinkRequestCall Metadata(ZLinkMessageMetadata metadata) => this;

        public IZLinkRequestCall Timeout(TimeSpan timeout)
        {
            onTimeout?.Invoke(timeout);
            return this;
        }

        public ZLinkRequest<TReply> Async<TReply>(CancellationToken cancellationToken = default)
        {
            if (typeof(TReply) != typeof(PerfEchoReply))
                throw new NotSupportedException(typeof(TReply).FullName);
            var pending = send();
            return new ZLinkRequest<TReply>(pending.Admitted, CastAsync<TReply>(pending.Reply));
        }

        private static async ValueTask<TReply> CastAsync<TReply>(ValueTask<PerfEchoReply> reply) =>
            (TReply)(object)await reply.ConfigureAwait(false);

        public ValueTask<TReply> Yield<TReply>(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    [Fact]
    public async Task CallTimeoutFromUsesPhaseEndPlusDrainMinusIssuedWithoutClockDrift()
    {
        const int drainTimeoutMs = 70;
        var config = Config(.5) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            channelName = "channel",
            workload = TestWorkload.Create(
                .5,
                .5,
                connections: null,
                logicalStreams: 1,
                drainTimeoutMs: drainTimeoutMs,
                setupTimeoutMs: 90
            ),
        };
        using var measurement = new Measurement(config, true);
        var observed = new List<(TimeSpan Timeout, long Issued)>();
        var firstSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pauseAfterFirst = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var count = 0;
        var client = new FakeRouteClient(
            request =>
            {
                var reply = PayloadPattern.Reply(request, 1);
                if (measurement.Phase == "setup")
                    return new(ValueTask.CompletedTask, ValueTask.FromResult(reply));
                if (Interlocked.Increment(ref count) == 1)
                {
                    firstSeen.TrySetResult();
                    return new(new ValueTask(pauseAfterFirst.Task), ValueTask.FromResult(reply));
                }
                return new(ValueTask.CompletedTask, ValueTask.FromResult(reply));
            },
            onRequestTimeout: (timeout, request) =>
            {
                if (measurement.Phase != "setup")
                    observed.Add((timeout, DecimalText.I64(request.sentTicks)));
            }
        );
        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        try
        {
            await firstSeen.Task.WaitAsync(TimeSpan.FromSeconds(2));
        }
        finally
        {
            pauseAfterFirst.TrySetResult();
            await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        }

        Assert.NotEmpty(observed);
        var drainNs = drainTimeoutMs * PerfClock.NanosecondsPerMillisecond;
        foreach (var (timeout, issued) in observed)
        {
            // started (used by CallTimeoutFrom) is read before request.sentTicks, so the timeout from
            // started is never below the one from sentTicks. Only the lower bound catches a clock read
            // after submit. The upper bound is loose (+1 s) so that load cannot fail it; it rejects only
            // gross errors and is too wide to catch a second 70 ms drain.
            var remaining = Math.Max(1L, measurement.EndTicks + drainNs - issued);
            var expectedMs = (remaining + PerfClock.NanosecondsPerMillisecond - 1)
                / PerfClock.NanosecondsPerMillisecond;
            Assert.InRange(
                timeout,
                TimeSpan.FromMilliseconds(expectedMs),
                TimeSpan.FromMilliseconds(expectedMs + 1000)
            );
        }

        var deadline = measurement.EndTicks + drainNs;
        Assert.Equal(
            TimeSpan.FromMilliseconds(1),
            measurement.CallTimeoutFrom(deadline - 1)
        );
        Assert.Equal(
            TimeSpan.FromMilliseconds(1),
            measurement.CallTimeoutFrom(deadline)
        );
        Assert.Equal(
            TimeSpan.FromMilliseconds(2),
            measurement.CallTimeoutFrom(deadline - PerfClock.NanosecondsPerMillisecond - 1)
        );
    }

    [Fact]
    public async Task ComparisonSendInlineCompletionKeepsOutcomeAccounting()
    {
        var config = Config(.05) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            mode = "send",
            channelName = "channel",
            workload = TestWorkload.Create(.05, .05, connections: null, logicalStreams: 1),
        };
        using var measurement = new Measurement(config, true);
        var submitted = 0L;
        var client = new FakeRouteClient(
            _ => throw new NotSupportedException(),
            request =>
            {
                if (measurement.Phase != "setup")
                    Interlocked.Increment(ref submitted);
                return ValueTask.CompletedTask;
            }
        );
        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));

        var snapshot = measurement.Snapshot(null);
        Assert.True(Volatile.Read(ref submitted) >= 2);
        var sent = DecimalText.U64((string)snapshot.metrics["messages.sent"]!);
        var completed = DecimalText.U64((string)snapshot.metrics["messages.completed"]!);
        var inflightAtEnd = DecimalText.U64((string)snapshot.metrics["messages.inflightAtEnd"]!);
        Assert.Equal("0", snapshot.metrics["messages.failed"]);
        Assert.True(completed >= 2);
        Assert.Equal(sent, completed + inflightAtEnd);
        Assert.Equal(
            snapshot.metrics["messages.sent"],
            snapshot.metrics["applicationMessages.send"]
        );
    }

    [Fact]
    public async Task RecordReplyUsesCallerReceivedTicksAtWindowEnd()
    {
        using var measurement = new Measurement(Config(.2), true);
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), null).accepted);
        var request = measurement.Request(0, 1);

        // Before window.End, passing received == window.End must NOT count.
        measurement.RecordReply(request, measurement.EndTicks);
        var beforeEnd = measurement.Snapshot(null);
        Assert.Equal("0", beforeEnd.metrics["applicationMessages.reply"]);

        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));

        // After window.End, passing received == window.End - 1 MUST count.
        measurement.RecordReply(request, measurement.EndTicks - 1);
        var afterEnd = measurement.Snapshot(null);
        Assert.Equal("1", afterEnd.metrics["applicationMessages.reply"]);
    }

    [Fact]
    public async Task DirectionalArrayMatchesSnapshotKeysAndClearsOnReset()
    {
        var config = Config(.5);
        using var measurement = new Measurement(config, true);
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), null).accepted);
        var started = measurement.EndTicks - 1;
        var request = measurement.Request(0, 1);

        Assert.True(measurement.BeginOperation(started, "request"));
        Assert.True(measurement.CompleteOperation(started, completedTicks: started));
        for (var i = 0; i < 2; i++)
        {
            Assert.True(measurement.BeginOperation(started, "send"));
            Assert.True(measurement.CompleteOperation(started, completedTicks: started));
        }
        for (var i = 0; i < 3; i++)
        {
            Assert.True(measurement.BeginOperation(started, "event"));
            Assert.True(measurement.CompleteOperation(started, completedTicks: started));
        }
        for (var i = 0; i < 4; i++)
            measurement.RecordReply(request, started);

        var snapshot = measurement.Snapshot(null);
        var payloadSize = (ulong)config.workload.payloadSize;
        Assert.Equal("1", snapshot.metrics["applicationMessages.request"]);
        Assert.Equal("2", snapshot.metrics["applicationMessages.send"]);
        Assert.Equal("4", snapshot.metrics["applicationMessages.reply"]);
        Assert.Equal("3", snapshot.metrics["applicationMessages.event"]);
        Assert.Equal(DecimalText.Of(1UL * payloadSize), snapshot.metrics["applicationPayloadBytes.request"]);
        Assert.Equal(DecimalText.Of(2UL * payloadSize), snapshot.metrics["applicationPayloadBytes.send"]);
        Assert.Equal(DecimalText.Of(4UL * payloadSize), snapshot.metrics["applicationPayloadBytes.reply"]);
        Assert.Equal(DecimalText.Of(3UL * payloadSize), snapshot.metrics["applicationPayloadBytes.event"]);

        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(measurement.Reset(Reset(measurement), null).ok);
        var cleared = measurement.Snapshot(null);
        foreach (var direction in new[] { "request", "send", "reply", "event" })
        {
            Assert.Equal("0", cleared.metrics["applicationMessages." + direction]);
            Assert.Equal("0", cleared.metrics["applicationPayloadBytes." + direction]);
        }
    }

    [Fact]
    public async Task CallDeadlineUsesSetupTimeoutThenPhaseEndPlusDrain()
    {
        var config = Config(.01) with
        {
            workload = TestWorkload.Create(.01, .01, drainTimeoutMs: 70, setupTimeoutMs: 90),
        };
        using var measurement = new Measurement(config, true);
        var setupDeadline = measurement.CallDeadlineTicks();
        Assert.InRange(setupDeadline - PerfClock.Now, 1L, 90_000_000L);

        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), null).accepted);
        Assert.Equal(measurement.EndTicks + 70_000_000L, measurement.CallDeadlineTicks());
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task WarmupWaitsForOperationsAndHandlersBeforeCompleting(
        bool pendingOperation,
        bool handlerLast
    )
    {
        using var measurement = new Measurement(Config(), true);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        long started = 0;
        var handlerActive = false;
        var operationActive = false;
        Assert.True(
            measurement
                .Start(
                    Trigger(measurement, "warmup", "0"),
                    () =>
                    {
                        measurement.HandlerEnter();
                        handlerActive = true;
                        if (pendingOperation)
                        {
                            Assert.True(measurement.BeginOperation(out started));
                            operationActive = true;
                        }
                        entered.SetResult();
                        return Task.CompletedTask;
                    }
                )
                .accepted
        );
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
        try
        {
            await Task.Delay(80);
            if (pendingOperation)
            {
                if (handlerLast)
                {
                    measurement.CompleteOperation(started);
                    operationActive = false;
                }
                else
                {
                    measurement.HandlerExit();
                    handlerActive = false;
                }
            }
            var reset = measurement.Reset(Reset(measurement), null);
            Assert.False(
                measurement.PhaseTask.IsCompleted,
                $"Warmup completed with unfinished work; reset ok={reset.ok}, reason={reset.reason}"
            );
            Assert.False(measurement.WaitForOperationsAsync().IsCompleted);
            Assert.False(reset.ok);
        }
        finally
        {
            if (operationActive)
                measurement.CompleteOperation(started);
            if (handlerActive)
                measurement.HandlerExit();
            await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        }
        Assert.True(measurement.Reset(Reset(measurement), null).ok);
    }

    [Fact]
    public async Task DrainWaitTracksEachBusyPeriodWhenOperationsAndHandlersExitTogether()
    {
        using var measurement = new Measurement(Config(1), true);
        var pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), () => pending.Task).accepted);
        try
        {
            for (var round = 0; round < 2; round++)
            {
                const int workers = 16;
                var started = new long[workers];
                for (var i = 0; i < workers; i++)
                {
                    Assert.True(measurement.BeginOperation(out started[i]));
                    measurement.HandlerEnter();
                }

                var drained = measurement.WaitForOperationsAsync();
                Assert.False(drained.IsCompleted);
                var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var exits = started.SelectMany(ticks => new[]
                {
                    CompleteAsync(ticks, release.Task),
                    ExitAsync(release.Task),
                }).ToArray();
                release.SetResult();
                await drained.WaitAsync(TimeSpan.FromSeconds(2));
                var expected = ((round + 1) * workers).ToString(CultureInfo.InvariantCulture);
                var snapshot = measurement.Snapshot(null);
                Assert.Equal(expected, snapshot.metrics["messages.completed"]);
                Assert.Equal(expected, Assert.IsType<HistogramSnapshot>(snapshot.histograms["latencyMs"]).count);
                Assert.Equal("0", snapshot.metrics["messages.inflightAtEnd"]);
                await Task.WhenAll(exits);
            }
        }
        finally
        {
            pending.SetResult();
            await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        }

        async Task CompleteAsync(long ticks, Task release)
        {
            await release;
            Assert.True(measurement.CompleteOperation(ticks, completedTicks: ticks + 1));
        }

        async Task ExitAsync(Task release)
        {
            await release;
            measurement.HandlerExit();
        }
    }

    [Fact]
    public async Task MeasuredPhaseSealsAtWindowEndWithAnOutstandingOperation()
    {
        var config = Config(.01) with
        {
            workload = TestWorkload.Create(.01, .01, drainTimeoutMs: 200, setupTimeoutMs: 90),
        };
        using var measurement = new Measurement(config, true);
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), null).accepted);
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(measurement.Reset(Reset(measurement), null).ok);

        var issued = new TaskCompletionSource<long>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var producerFinished = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Assert.True(
            measurement
                .Start(
                    Trigger(measurement, "measured", "1"),
                    async () =>
                    {
                        Assert.True(measurement.BeginOperation(out var started));
                        issued.TrySetResult(started);
                        await release.Task;
                        measurement.CompleteOperation(started);
                        producerFinished.TrySetResult();
                    }
                )
                .accepted
        );
        var operationStarted = await issued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        try
        {
            await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
            var snapshot = measurement.Snapshot(null);
            Assert.Equal("complete", snapshot.phase);
            Assert.Equal("1", snapshot.metrics["messages.sent"]);
            Assert.Equal("0", snapshot.metrics["messages.completed"]);
            Assert.Equal("1", snapshot.metrics["messages.inflightAtEnd"]);
            Assert.False(measurement.CompleteOperation(operationStarted));
        }
        finally
        {
            release.TrySetResult();
            await producerFinished.Task.WaitAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task ConcurrentCompletionsAtSealMatchTheAcceptedLatencySamples()
    {
        using var measurement = new Measurement(Config(.15), true);
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), null).accepted);
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(measurement.Reset(Reset(measurement), null).ok);

        var issued = new TaskCompletionSource<long[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var sealing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseSeal = new ManualResetEventSlim();
        measurement.SamplePublicState = () =>
        {
            sealing.TrySetResult();
            if (!releaseSeal.Wait(TimeSpan.FromSeconds(5)))
                throw new TimeoutException("The test did not release the window seal.");
            return new { };
        };

        const int racers = 32;
        Assert.True(measurement.Start(Trigger(measurement, "measured", "1"), () =>
        {
            var started = new long[racers + 3];
            for (var i = 0; i < started.Length; i++)
                Assert.True(measurement.BeginOperation(out started[i]));
            Assert.True(measurement.CompleteOperation(started[0], completedTicks: started[0] + 1));
            Assert.False(measurement.CompleteOperation(started[1], new TimeoutException(),
                started[1] + 1));
            issued.SetResult(started);
            return Task.CompletedTask;
        }).accepted);

        var started = await issued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completions = Enumerable.Range(0, racers).Select(CompleteAsync).ToArray();
        try
        {
            await sealing.Task.WaitAsync(TimeSpan.FromSeconds(2));
            while (PerfClock.Now < measurement.EndTicks)
                await Task.Delay(TimeSpan.FromTicks(Math.Max(1, (measurement.EndTicks - PerfClock.Now) / 100)));
        }
        finally
        {
            release.SetResult();
            releaseSeal.Set();
        }
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(2));
        var accepted = await Task.WhenAll(completions).WaitAsync(TimeSpan.FromSeconds(2));
        Assert.False(measurement.CompleteOperation(started[^1], new InvalidOperationException(),
            started[^1] + 1));

        var snapshot = measurement.Snapshot(null);
        var count = 1 + accepted.Count(value => value != 0);
        Assert.Equal(DecimalText.Of((ulong)count), snapshot.metrics["messages.completed"]);
        Assert.Equal("1", snapshot.metrics["messages.timeout"]);
        Assert.Equal("0", snapshot.metrics["messages.failed"]);
        Assert.Equal(DecimalText.Of((ulong)started.Length), snapshot.metrics["load.inflight.max"]);
        var end = measurement.EndTicks;
        var area = 2L + (end - started[^1]);
        for (var i = 0; i < racers; i++)
            area += accepted[i] == 0 ? end - started[i + 2] : accepted[i];
        Assert.Equal(
            (double)area / (end - measurement.StartTicks),
            Assert.IsType<double>(snapshot.metrics["load.inflight.mean"])
        );
        Assert.Equal(DecimalText.Of((ulong)(started.Length - count - 1)),
            snapshot.metrics["messages.inflightAtEnd"]);
        Assert.Single(measurement.ErrorEvidence);
        var latency = Assert.IsType<HistogramSnapshot>(snapshot.histograms["latencyMs"]);
        Assert.Equal(DecimalText.Of((ulong)count), latency.count);
        Assert.Equal(DecimalText.Of((ulong)(1 + accepted.Sum())), latency.sumNs);
        var expected = new Histogram();
        expected.Record(1);
        foreach (var elapsed in accepted.Where(value => value != 0))
            expected.Record(elapsed);
        Assert.Equal(expected.Snapshot().counts, latency.counts);
        Assert.Equal(expected.Snapshot().overflow, latency.overflow);
        Assert.Equal(expected.Snapshot().maxNs, latency.maxNs);

        async Task<long> CompleteAsync(int i)
        {
            await release.Task;
            var begin = started[i + 2];
            var elapsed = 1L << i;
            return measurement.CompleteOperation(begin, completedTicks:
                Math.Min(begin + elapsed, measurement.EndTicks - 1))
                ? Math.Min(elapsed, measurement.EndTicks - 1 - begin)
                : 0;
        }
    }

    [Fact]
    public async Task CompleteOperationReturnsWhetherSuccessWasInsideTheWindow()
    {
        using var measurement = new Measurement(Config(), true);
        Func<long, Exception?, long?, bool> complete = measurement.CompleteOperation;
        Assert.Equal("0", measurement.Snapshot(null).metrics["messages.inflightAtEnd"]);
        Assert.True(
            measurement
                .Start(
                    Trigger(measurement, "warmup", "0"),
                    () =>
                    {
                        Assert.True(measurement.BeginOperation(out var first));
                        Assert.True(complete(first, null, measurement.EndTicks - 1));
                        Assert.True(measurement.BeginOperation(out var second));
                        Assert.False(complete(second, null, measurement.EndTicks));
                        return Task.CompletedTask;
                    }
                )
                .accepted
        );
        await measurement.PhaseTask;
        var snapshot = measurement.Snapshot(null);
        Assert.Equal("1", snapshot.metrics["messages.completed"]);
        Assert.Equal("1", snapshot.metrics["messages.inflightAtEnd"]);
    }

    [Fact]
    public void PayloadValidatesEveryByteAndCanonicalPaddedBase64()
    {
        foreach (var size in new[] { 1024, 4096 })
        {
            var pattern = new PayloadPattern(size);
            pattern.Validate(pattern.Base64);
            var bytes = Convert.FromBase64String(pattern.Base64);
            Assert.Equal(size, bytes.Length);
            Assert.Equal(29, bytes[0]);
            bytes[size - 1] ^= 1;
            Assert.Throws<PerfValidationException>(() =>
                pattern.Validate(Convert.ToBase64String(bytes))
            );
            Assert.Throws<PerfValidationException>(() => pattern.Validate(pattern.Base64 + "\n"));
        }
    }

    [Fact]
    public void HistogramKeepsExactSumOverflowAndInclusiveBounds()
    {
        var bounds = Histogram.Bounds;
        var firstBoundaryNs = checked((long)(bounds[0] * 1_000_000));
        var firstAboveNs = firstBoundaryNs + 1;
        var overflowNs = checked((long)(bounds[^1] * 1_000_000) + 1);
        var histogram = new Histogram();
        histogram.Record(firstBoundaryNs);
        histogram.Record(firstAboveNs);
        histogram.Record(overflowNs);
        Dictionary<string, object?> metrics = [],
            histograms = [];
        Dictionary<string, NullReason> reasons = [];
        histogram.Export("latencyMs", "latency", metrics, histograms, reasons);
        var snapshot = histogram.Snapshot();
        Assert.Equal(bounds, snapshot.bounds);
        Assert.Equal("1", snapshot.counts[0]);
        Assert.Equal("1", snapshot.counts[1]);
        Assert.Equal("1", snapshot.overflow);
        Assert.Equal("3", snapshot.count);
        Assert.Equal(
            (firstBoundaryNs + firstAboveNs + overflowNs).ToString(CultureInfo.InvariantCulture),
            snapshot.sumNs
        );
        Assert.Equal(bounds[1], metrics["latency.p50Ms"]);
        Assert.Null(metrics["latency.p95Ms"]);
        Assert.Equal("nearest-rank-bucket-upper-bound-capped-by-max", snapshot.percentileMethod);
        Assert.Equal("HISTOGRAM_OVERFLOW", reasons["/metrics/latency.p95Ms"].code);
        Assert.Equal(snapshot.bounds[^1], reasons["/metrics/latency.p95Ms"].lowerBoundMs);
        Assert.Equal(overflowNs / 1_000_000d, metrics["latency.maxMs"]);
    }

    [Fact]
    public void HistogramCapsRegularBucketPercentileAtObservedMaximum()
    {
        var sampleNs = checked((long)(Histogram.Bounds[0] * 1_000_000) + 1);
        var histogram = new Histogram();
        histogram.Record(sampleNs);
        Dictionary<string, object?> metrics = [],
            histograms = [];
        Dictionary<string, NullReason> reasons = [];
        histogram.Export("latencyMs", "latency", metrics, histograms, reasons);
        Assert.Equal(sampleNs / 1_000_000d, metrics["latency.p50Ms"]);
        Assert.Equal(sampleNs / 1_000_000d, metrics["latency.p95Ms"]);
        Assert.DoesNotContain("/metrics/latency.p95Ms", reasons.Keys);
    }

    [Fact]
    public void EmptyHistogramHasReasonsForEveryLatencyAndMax()
    {
        Dictionary<string, object?> metrics = [],
            histograms = [];
        Dictionary<string, NullReason> reasons = [];
        new Histogram().Export("latencyMs", "latency", metrics, histograms, reasons);
        Assert.All(metrics.Values, Assert.Null);
        Assert.Equal(6, reasons.Count);
        Assert.All(reasons.Values, value => Assert.Equal("NO_SAMPLES", value.code));
    }

    [Fact]
    public void HistogramBinarySearchMatchesBoundariesAndOverflow()
    {
        var bounds = Histogram.Bounds;
        var first = checked((long)(bounds[0] * 1_000_000));
        var midIndex = bounds.Length / 2;
        var mid = checked((long)(bounds[midIndex] * 1_000_000));
        var last = checked((long)(bounds[^1] * 1_000_000));
        long[] samples =
        [
            0,
            first - 1,
            first,
            first + 1,
            mid,
            mid + 1,
            last,
            last + 1,
        ];
        var histogram = new Histogram();
        long expectedSum = 0;
        foreach (var sample in samples)
        {
            histogram.Record(sample);
            expectedSum += sample;
        }
        var snapshot = histogram.Snapshot();
        Assert.Equal("3", snapshot.counts[0]);
        Assert.Equal("1", snapshot.counts[1]);
        Assert.Equal("1", snapshot.counts[midIndex]);
        Assert.Equal("1", snapshot.counts[midIndex + 1]);
        Assert.Equal("1", snapshot.counts[^1]);
        Assert.Equal("1", snapshot.overflow);
        Assert.Equal(samples.Length.ToString(CultureInfo.InvariantCulture), snapshot.count);
        Assert.Equal(expectedSum.ToString(CultureInfo.InvariantCulture), snapshot.sumNs);
        Assert.Equal((last + 1).ToString(CultureInfo.InvariantCulture), snapshot.maxNs);
    }

    [Fact]
    public void HistogramSumKeepsExactUInt128BeyondU64Max()
    {
        var expectedTotal = (System.Numerics.BigInteger)long.MaxValue * 3;
        var recorded = new Histogram();
        recorded.Record(long.MaxValue);
        recorded.Record(long.MaxValue);
        recorded.Record(long.MaxValue);
        var recordedSnapshot = recorded.Snapshot();
        Assert.Equal("3", recordedSnapshot.count);
        Assert.Equal("3", recordedSnapshot.overflow);
        Assert.Equal(expectedTotal.ToString(CultureInfo.InvariantCulture), recordedSnapshot.sumNs);
        Assert.Equal(long.MaxValue.ToString(CultureInfo.InvariantCulture), recordedSnapshot.maxNs);

        var left = new Histogram();
        left.Record(long.MaxValue);
        left.Record(long.MaxValue);
        var right = new Histogram();
        right.Record(long.MaxValue);
        left.Merge(right);
        var mergedSnapshot = left.Snapshot();
        Assert.Equal(recordedSnapshot.counts, mergedSnapshot.counts);
        Assert.Equal(recordedSnapshot.overflow, mergedSnapshot.overflow);
        Assert.Equal(recordedSnapshot.count, mergedSnapshot.count);
        Assert.Equal(recordedSnapshot.sumNs, mergedSnapshot.sumNs);
        Assert.Equal(recordedSnapshot.maxNs, mergedSnapshot.maxNs);
        Dictionary<string, object?> metrics = [],
            histograms = [];
        Dictionary<string, NullReason> reasons = [];
        left.Export("latencyMs", "latency", metrics, histograms, reasons);
        Assert.Equal(
            (double)expectedTotal / 3 / 1_000_000,
            Assert.IsType<double>(metrics["latency.meanMs"])
        );
    }

    [Theory]
    [InlineData("01")]
    [InlineData("+1")]
    [InlineData("-0")]
    [InlineData("18446744073709551616")]
    public void DecimalU64RejectsNoncanonicalOrOutOfRange(string value) =>
        Assert.Throws<JsonException>(() => DecimalText.U64(value));

    [Fact]
    public void JsonPreservesAll64BitsAndRejectsNumberTokens()
    {
        var json = PerfJson.Write(new { unsigned = ulong.MaxValue, signed = long.MinValue });
        Assert.Contains("\"18446744073709551615\"", json);
        Assert.Contains("\"-9223372036854775808\"", json);
        Assert.Equal(ulong.MaxValue, PerfJson.Read<ulong>("\"18446744073709551615\""));
        Assert.Throws<JsonException>(() => PerfJson.Read<ulong>("18446744073709551615"));
        Assert.Throws<JsonException>(() =>
            PerfJson.Read<ResetRequest>("{\"runId\":\"a\",\"cellId\":\"b\"}")
        );
        Assert.Throws<JsonException>(() =>
            PerfJson.Read<ResetRequest>("{\"runId\":\"a\",\"cellId\":\"b\",\"resetSeq\":1}")
        );
    }

    [Fact]
    public async Task ResetRejectsAnOutstandingWarmupAndMeasuredCannotStartBeforeReset()
    {
        using var measurement = new Measurement(Config(), true);
        var outstanding = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Assert.True(
            measurement
                .Start(
                    Trigger(measurement, "warmup", "0"),
                    async () =>
                    {
                        Assert.True(measurement.BeginOperation(out var started));
                        await outstanding.Task;
                        measurement.CompleteOperation(started);
                    }
                )
                .accepted
        );
        await Task.Delay(80); // Test controls a pending operation beyond the warmup window.
        Assert.False(measurement.Reset(Reset(measurement), null).ok);
        Assert.False(measurement.Start(Trigger(measurement, "measured", "1"), null).accepted);
        outstanding.SetResult();
        await measurement.PhaseTask;
        var ack = measurement.Reset(Reset(measurement), null);
        Assert.True(ack.ok);
        Assert.Same(ack, measurement.Reset(Reset(measurement), null));
        Assert.False(measurement.Reset(Reset(measurement, "0"), null).ok);
        Assert.True(measurement.Start(Trigger(measurement, "measured", "1"), null).accepted);
        Assert.False(measurement.Reset(Reset(measurement), null).ok);
        await measurement.PhaseTask;
        Assert.Same(ack, measurement.Reset(Reset(measurement), null));
    }

    [Fact]
    public async Task PublicStatusSamplingDoesNotHoldTheApplicationCounterLock()
    {
        using var measurement = new Measurement(Config(.12), true);
        measurement.SamplePublicState = () =>
        {
            var read = Task.Run(() => measurement.Phase);
            Assert.True(
                read.Wait(TimeSpan.FromSeconds(1)),
                "Public status observation held the application counter lock."
            );
            return new { phase = read.Result };
        };
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), null).accepted);
        await measurement.PhaseTask;
    }

    [Fact]
    public async Task OperationsStillPendingAtWindowEndAreCountedAsInflightAtEnd()
    {
        using var measurement = new Measurement(Config(.08), true);
        measurement.Start(Trigger(measurement, "warmup", "0"), null);
        await measurement.PhaseTask;
        Assert.True(measurement.Reset(Reset(measurement), null).ok);
        var pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        Func<Task> workload = async () =>
        {
            Interlocked.Increment(ref calls);
            Assert.True(measurement.BeginOperation(out var started));
            entered.SetResult();
            await pending.Task;
            measurement.CompleteOperation(started);
        };
        var trigger = Trigger(measurement, "measured", "1");
        Assert.True(measurement.Start(trigger, workload).accepted);
        Assert.Equal("alreadyStarted", measurement.Start(trigger, workload).state);
        await entered.Task;
        await Task.Delay(100);
        Assert.False(measurement.BeginOperation(out _));
        pending.SetResult();
        await measurement.PhaseTask;
        var snapshot = measurement.Snapshot(null);
        Assert.Equal(1, calls);
        Assert.Equal("1", snapshot.metrics["messages.sent"]);
        Assert.Equal("0", snapshot.metrics["messages.completed"]);
        Assert.Equal("0", snapshot.metrics["messages.failed"]);
        Assert.Equal("0", snapshot.metrics["messages.timeout"]);
        Assert.Equal("0", snapshot.metrics["messages.cancelled"]);
        Assert.Equal("1", snapshot.metrics["messages.inflightAtEnd"]);
        Assert.Equal(
            "1",
            Sum(
                "messages.completed",
                "messages.failed",
                "messages.timeout",
                "messages.cancelled",
                "messages.inflightAtEnd"
            )
        );
        Assert.DoesNotContain("messages.settleCompleted", snapshot.metrics.Keys);
        Assert.DoesNotContain("settleLatencyMs", snapshot.histograms.Keys);
        Assert.Equal(0.0, snapshot.metrics["throughput.kops"]);
        Assert.Equal("0", Assert.IsType<HistogramSnapshot>(snapshot.histograms["latencyMs"]).count);

        string Sum(params string[] keys) =>
            keys.Aggregate(0UL, (total, key) => total + ulong.Parse((string)snapshot.metrics[key]!))
                .ToString();
    }

    [Fact]
    public async Task ComparisonRequestTimeoutUsesIssuedTickNotPostSubmitClock()
    {
        const int drainTimeoutMs = 70;
        const long delayNs = 25 * PerfClock.NanosecondsPerMillisecond;
        var config = Config(.15) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            channelName = "channel",
            workload = TestWorkload.Create(
                .15,
                .15,
                connections: null,
                logicalStreams: 1,
                drainTimeoutMs: drainTimeoutMs,
                setupTimeoutMs: 90
            ),
        };
        using var measurement = new Measurement(config, true);
        var observed = new List<(TimeSpan Timeout, long Issued)>();
        var delayed = 0;
        var inner = new FakeRouteClient(
            request =>
                new(
                    ValueTask.CompletedTask,
                    ValueTask.FromResult(PayloadPattern.Reply(request, 1))
                ),
            onRequestTimeout: (timeout, request) =>
            {
                if (measurement.Phase != "setup")
                    lock (observed)
                        observed.Add((timeout, DecimalText.I64(request.sentTicks)));
            }
        );
        var client = new DelayingRouteClient(
            inner,
            _ =>
            {
                if (measurement.Phase == "setup")
                    return;
                if (Interlocked.Increment(ref delayed) != 1)
                    return;
                var target = PerfClock.Now + delayNs;
                while (PerfClock.Now < target)
                    Thread.Sleep(1);
            }
        );
        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(5));

        List<(TimeSpan Timeout, long Issued)> snapshot;
        lock (observed)
            snapshot = [.. observed];
        Assert.NotEmpty(snapshot);
        var drainNs = drainTimeoutMs * PerfClock.NanosecondsPerMillisecond;
        var (firstTimeout, firstIssued) = snapshot[0];
        var remaining = Math.Max(1L, measurement.EndTicks + drainNs - firstIssued);
        var expectedMs = (remaining + PerfClock.NanosecondsPerMillisecond - 1)
            / PerfClock.NanosecondsPerMillisecond;
        // started is captured at or before request.sentTicks, so the timeout computed from started
        // must be >= ceil((end + drain - sentTicks) / 1ms) even after RequestToChannel stalls 25ms.
        Assert.InRange(
            firstTimeout,
            TimeSpan.FromMilliseconds(expectedMs),
            TimeSpan.FromMilliseconds(expectedMs + 1000)
        );
    }

    [Fact]
    public async Task ComparisonSendFailureStopsStreamInsteadOfContinuingAfterWrapper()
    {
        var config = Config(.05) with
        {
            scenario = "stream-clientserver-comparison",
            topology = "clientserver",
            mode = "send",
            channelName = "channel",
            workload = TestWorkload.Create(.05, .05, connections: null, logicalStreams: 1),
        };
        using var measurement = new Measurement(config, true);
        var submitted = 0;
        var client = new FakeRouteClient(
            _ => throw new NotSupportedException(),
            request =>
            {
                if (measurement.Phase == "setup")
                    return ValueTask.CompletedTask;
                return Interlocked.Increment(ref submitted) == 1
                    ? ValueTask.FromException(new InvalidOperationException("send failed"))
                    : ValueTask.CompletedTask;
            }
        );
        var readiness = new ObjectsReadiness(false, "");
        var scenario = new ChannelEchoOnlyScenario(
            client,
            measurement,
            null!,
            new FakeClientServerRuntime(),
            readiness
        );
        await scenario.PrepareAsync(CancellationToken.None);
        Assert.True(measurement.Start(Trigger(measurement, "warmup", "0"), scenario.RunAsync).accepted);
        await measurement.PhaseTask.WaitAsync(TimeSpan.FromSeconds(5));

        var snapshot = measurement.Snapshot(null);
        Assert.Equal(1, Volatile.Read(ref submitted));
        Assert.Equal("1", snapshot.metrics["messages.sent"]);
        Assert.Equal("1", snapshot.metrics["messages.failed"]);
        Assert.Equal("0", snapshot.metrics["messages.completed"]);
    }

    private sealed class DelayingRouteClient(
        IZLinkRouteClient inner,
        Action<PerfEchoRequest> beforeRequest
    ) : IZLinkRouteClient
    {
        public IZLinkSendCall SendToNode<TMessage>(
            string meshName,
            Systems.Zlink.RoutingId targetNodeRid,
            TMessage message
        ) => inner.SendToNode(meshName, targetNodeRid, message);

        public IZLinkRequestCall RequestToNode<TRequest>(
            string meshName,
            Systems.Zlink.RoutingId targetNodeRid,
            TRequest request
        ) => inner.RequestToNode(meshName, targetNodeRid, request);

        public IZLinkSendCall SendToChannel<TMessage>(string channelName, TMessage message) =>
            inner.SendToChannel(channelName, message);

        public IZLinkRequestCall RequestToChannel<TRequest>(string channelName, TRequest request)
        {
            beforeRequest((PerfEchoRequest)(object)request!);
            return inner.RequestToChannel(channelName, request);
        }
    }

    [Fact]
    public async Task PublicOperationCanceledExceptionIsClassifiedAsCancelled()
    {
        using var measurement = new Measurement(Config(), true);
        Assert.True(
            measurement
                .Start(
                    Trigger(measurement, "warmup", "0"),
                    () =>
                    {
                        Assert.True(measurement.BeginOperation(out var started));
                        measurement.CompleteOperation(
                            started,
                            new OperationCanceledException("test cancellation")
                        );
                        return Task.CompletedTask;
                    }
                )
                .accepted
        );
        await measurement.PhaseTask;
        var snapshot = measurement.Snapshot(null);
        Assert.Equal("1", snapshot.metrics["messages.cancelled"]);
        Assert.Equal("0", snapshot.metrics["messages.failed"]);
        Assert.Equal("0", snapshot.metrics["messages.timeout"]);
    }
}
