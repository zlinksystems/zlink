using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Xunit;

namespace ZLink.Framework.Perf.Tests;

// Direct tests for Comparison.RunWindow; kept separate so the test-only
// commit still compiles against unmodified code.
public sealed class ComparisonWindowTests
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        PropertyNameCaseInsensitive = false,
        NumberHandling = System.Text.Json.Serialization.JsonNumberHandling.Strict,
    };

    private static global::EchoRequest[] CreateRequests(int concurrency, string payload = "AAAA") =>
        Enumerable
            .Range(0, concurrency)
            .Select(clientId => Comparison.StreamRequest("run", "cell", clientId, payload))
            .ToArray();

    private static global::EchoReply Decode(byte[] bytes) =>
        JsonSerializer.Deserialize<global::EchoReply>(bytes, Json)!;

    private static byte[] ReplyBytes(global::EchoRequest request, string? sequence = null)
    {
        var reply = new global::EchoReply(
            request.RunId,
            request.CellId,
            request.ResetSeq,
            request.Phase,
            request.ClientId,
            sequence ?? request.Sequence,
            request.CorrelationId,
            "123",
            "clock",
            request.Payload
        );
        return JsonSerializer.SerializeToUtf8Bytes(reply, Json);
    }

    [Fact]
    public async Task RequestAdvancesAfterAdmissionWithoutWaitingForReplies()
    {
        var requests = CreateRequests(1);
        var sequences = new ulong[1];
        var firstIssued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondIssued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var replies = new ConcurrentQueue<TaskCompletionSource<byte[]>>();
        var issued = new ConcurrentQueue<global::EchoRequest>();
        var count = 0;
        var now = Stopwatch.GetTimestamp();
        var end = now + Stopwatch.Frequency * 5;
        var deadline = end + Stopwatch.Frequency * 2;
        var drain = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var window = Comparison.RunWindow(
            1,
            end,
            deadline,
            "warmup",
            "cell",
            requests,
            sequences,
            bytes =>
            {
                var req = JsonSerializer.Deserialize<global::EchoRequest>(bytes, Json)!;
                issued.Enqueue(req);
                var reply = new TaskCompletionSource<byte[]>(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                replies.Enqueue(reply);
                var call = Interlocked.Increment(ref count);
                if (call == 1)
                {
                    firstIssued.TrySetResult();
                    return (Task.CompletedTask, (Task<byte[]>?)reply.Task);
                }
                if (call == 2)
                {
                    secondIssued.TrySetResult();
                    // Keep the stream paused at admission while we inspect in-flight state.
                    return (new TaskCompletionSource().Task, (Task<byte[]>?)reply.Task);
                }
                return (Task.CompletedTask, (Task<byte[]>?)reply.Task);
            },
            Decode,
            drain
        );

        await firstIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var advanced =
            await Task.WhenAny(secondIssued.Task, Task.Delay(5_000)) == secondIssued.Task;
        Assert.True(advanced, "Binding request waited for reply after admission.");
        Assert.Equal(new[] { "1", "2" }, issued.Select(r => r.Sequence).OrderBy(s => s).ToArray());
        // Abort via reply failure so the paused admission exits promptly with the first error.
        while (replies.TryDequeue(out var pending))
            pending.TrySetException(new InvalidOperationException("stop"));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            window.WaitAsync(TimeSpan.FromSeconds(2))
        );
    }

    [Fact]
    public async Task RequestWaitsForAdmissionBeforeStartingNextRequest()
    {
        var requests = CreateRequests(1);
        var sequences = new ulong[1];
        var admission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var firstIssued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondIssued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var count = 0;
        var now = Stopwatch.GetTimestamp();
        var end = now + Stopwatch.Frequency * 5;
        var deadline = end + Stopwatch.Frequency * 2;
        var drain = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var window = Comparison.RunWindow(
            1,
            end,
            deadline,
            "warmup",
            "cell",
            requests,
            sequences,
            bytes =>
            {
                var req = JsonSerializer.Deserialize<global::EchoRequest>(bytes, Json)!;
                var call = Interlocked.Increment(ref count);
                if (call == 1)
                {
                    firstIssued.TrySetResult();
                    return (admission.Task, (Task<byte[]>?)Task.FromResult(ReplyBytes(req)));
                }
                secondIssued.TrySetResult();
                return (
                    Task.CompletedTask,
                    (Task<byte[]>?)Task.FromException<byte[]>(new InvalidOperationException("stop"))
                );
            },
            Decode,
            drain
        );

        await firstIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var advancedBeforeAdmission =
            await Task.WhenAny(secondIssued.Task, Task.Delay(50)) == secondIssued.Task;
        Assert.False(advancedBeforeAdmission);
        Assert.Equal(1, Volatile.Read(ref count));
        admission.TrySetResult();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            window.WaitAsync(TimeSpan.FromSeconds(2))
        );
    }

    [Fact]
    public async Task RequestValidatesOutOfOrderRepliesAndFailsOnSequenceMismatch()
    {
        var requests = CreateRequests(1);
        var sequences = new ulong[1];
        var req1Ready = new TaskCompletionSource<global::EchoRequest>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var req2Ready = new TaskCompletionSource<global::EchoRequest>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var req3Ready = new TaskCompletionSource<global::EchoRequest>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reply1 = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reply2 = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reply3 = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var blockThird = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var count = 0;
        var now = Stopwatch.GetTimestamp();
        var end = now + Stopwatch.Frequency * 5;
        var deadline = end + Stopwatch.Frequency * 2;
        var drain = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var window = Comparison.RunWindow(
            1,
            end,
            deadline,
            "warmup",
            "cell",
            requests,
            sequences,
            bytes =>
            {
                var req = JsonSerializer.Deserialize<global::EchoRequest>(bytes, Json)!;
                var call = Interlocked.Increment(ref count);
                if (call == 1)
                {
                    req1Ready.TrySetResult(req);
                    return (Task.CompletedTask, (Task<byte[]>?)reply1.Task);
                }
                if (call == 2)
                {
                    req2Ready.TrySetResult(req);
                    return (Task.CompletedTask, (Task<byte[]>?)reply2.Task);
                }
                req3Ready.TrySetResult(req);
                return (blockThird.Task, (Task<byte[]>?)reply3.Task);
            },
            Decode,
            drain
        );

        var r1 = await req1Ready.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var r2 = await req2Ready.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var r3 = await req3Ready.Task.WaitAsync(TimeSpan.FromSeconds(2));
        // Complete reply 2 before reply 1 while the reused request DTO is already at sequence 3.
        reply2.TrySetResult(ReplyBytes(r2));
        reply1.TrySetResult(ReplyBytes(r1));
        var failedOnValidOutOfOrder = await Task.WhenAny(window, Task.Delay(50)) == window;
        Assert.False(failedOnValidOutOfOrder);
        reply3.TrySetResult(ReplyBytes(r3, sequence: "999"));
        await Assert.ThrowsAsync<InvalidDataException>(() =>
            window.WaitAsync(TimeSpan.FromSeconds(2))
        );
    }

    [Fact]
    public async Task RequestWarmupDrainsAllPendingRepliesAfterWindowEnd()
    {
        var requests = CreateRequests(1);
        var sequences = new ulong[1];
        var withheldIssued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var count = 0;
        var now = Stopwatch.GetTimestamp();
        var end = now + Stopwatch.Frequency / 5; // 200ms window
        var deadline = end + Stopwatch.Frequency * 2;
        var drain = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        global::EchoRequest? withheld = null;

        var window = Comparison.RunWindow(
            1,
            end,
            deadline,
            "warmup",
            "cell",
            requests,
            sequences,
            bytes =>
            {
                var req = JsonSerializer.Deserialize<global::EchoRequest>(bytes, Json)!;
                // The first reply is immediate, so nothing is in flight before the withheld one.
                if (Interlocked.Increment(ref count) == 2)
                {
                    withheld = req;
                    withheldIssued.TrySetResult();
                    return (Task.CompletedTask, (Task<byte[]>?)release.Task);
                }
                return (Task.CompletedTask, (Task<byte[]>?)Task.FromResult(ReplyBytes(req)));
            },
            Decode,
            drain
        );

        await withheldIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var finishedEarly = await Task.WhenAny(window, Task.Delay(400)) == window;
        Assert.False(finishedEarly);
        release.TrySetResult(ReplyBytes(withheld!));
        var (completed, _, submitted, peak) = await window.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(submitted >= 2);
        Assert.True(completed <= submitted);
        Assert.True(peak >= 1);
    }

    [Fact]
    public async Task RequestAdmissionAndReplyFailuresAbortWithoutUnobservedExceptions()
    {
        var unobserved = 0;
        EventHandler<UnobservedTaskExceptionEventArgs> handler = (_, args) =>
        {
            Interlocked.Increment(ref unobserved);
            args.SetObserved();
        };
        TaskScheduler.UnobservedTaskException += handler;
        try
        {
            var requests = CreateRequests(1);
            var sequences = new ulong[1];
            var now = Stopwatch.GetTimestamp();
            var end = now + Stopwatch.Frequency * 5;
            var deadline = end + Stopwatch.Frequency * 2;
            var drain = new CancellationTokenSource(TimeSpan.FromSeconds(5));

            var window = Comparison.RunWindow(
                1,
                end,
                deadline,
                "warmup",
                "cell",
                requests,
                sequences,
                _ =>
                {
                    var admission = Task.FromException(new InvalidOperationException("admission"));
                    var reply = Task.FromException<byte[]>(new InvalidOperationException("reply"));
                    return (admission, (Task<byte[]>?)reply);
                },
                Decode,
                drain
            );

            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                window.WaitAsync(TimeSpan.FromSeconds(2))
            );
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
    public async Task ReplyFailureWhileBlockedOnAdmissionIsNotMaskedByCancellation()
    {
        var requests = CreateRequests(1);
        var sequences = new ulong[1];
        var reply = new TaskCompletionSource<byte[]>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var issued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var now = Stopwatch.GetTimestamp();
        var end = now + Stopwatch.Frequency * 5;
        var deadline = end + Stopwatch.Frequency * 2;
        var drain = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var window = Comparison.RunWindow(
            1,
            end,
            deadline,
            "warmup",
            "cell",
            requests,
            sequences,
            _ =>
            {
                issued.TrySetResult();
                return (new TaskCompletionSource().Task, (Task<byte[]>?)reply.Task);
            },
            Decode,
            drain
        );

        await issued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        reply.TrySetException(new InvalidDataException("reply failed"));
        await Assert.ThrowsAsync<InvalidDataException>(() =>
            window.WaitAsync(TimeSpan.FromSeconds(2))
        );
    }

    // Framework streams await admission as is, so a wait on the drain token for each message would
    // slow only the binding. Cancellation callbacks run last-registered first: a stream that had
    // registered for its second message would report its own cancellation before the window does.
    [Fact]
    public async Task DrainTimeoutIsReportedByTheWindowNotByAStreamBlockedOnAdmission()
    {
        var requests = CreateRequests(1);
        var sequences = new ulong[1];
        var firstIssued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondIssued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var firstAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var count = 0;
        var now = Stopwatch.GetTimestamp();
        var end = now + Stopwatch.Frequency * 5;
        var deadline = end + Stopwatch.Frequency * 2;
        var drain = new CancellationTokenSource();

        var window = Comparison.RunWindow<byte[]>(
            1,
            end,
            deadline,
            "warmup",
            "cell",
            requests,
            sequences,
            _ =>
            {
                if (Interlocked.Increment(ref count) == 1)
                {
                    firstIssued.TrySetResult();
                    return (firstAdmission.Task, null);
                }
                secondIssued.TrySetResult();
                return (new TaskCompletionSource().Task, null);
            },
            Decode,
            drain
        );

        // RunWindow has returned, so the window already waits on the token when the second message goes.
        await firstIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        firstAdmission.TrySetResult();
        await secondIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await Task.Delay(50); // let the stream reach its wait on the second admission
        drain.Cancel();
        await Assert.ThrowsAsync<TimeoutException>(() => window.WaitAsync(TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task SendCountsCompletionAtAdmissionAndWaitsForPendingAdmission()
    {
        var requests = CreateRequests(1);
        var sequences = new ulong[1];
        var firstAdmission = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var firstIssued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondIssued = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var count = 0;
        var now = Stopwatch.GetTimestamp();
        var end = now + Stopwatch.Frequency / 4; // 250ms window
        var deadline = end + Stopwatch.Frequency * 2;
        var drain = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var window = Comparison.RunWindow<byte[]>(
            1,
            end,
            deadline,
            "warmup",
            "cell",
            requests,
            sequences,
            _ =>
            {
                var call = Interlocked.Increment(ref count);
                if (call == 1)
                {
                    firstIssued.TrySetResult();
                    return (firstAdmission.Task, null);
                }
                if (call == 2)
                    secondIssued.TrySetResult();
                return (Task.CompletedTask, null);
            },
            Decode,
            drain
        );

        await firstIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var advancedBeforeAdmission =
            await Task.WhenAny(secondIssued.Task, Task.Delay(50)) == secondIssued.Task;
        Assert.False(advancedBeforeAdmission);
        Assert.Equal(1, Volatile.Read(ref count));
        firstAdmission.TrySetResult();
        await secondIssued.Task.WaitAsync(TimeSpan.FromSeconds(2));
        var (completed, _, submitted, peak) = await window.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(submitted >= 2);
        Assert.True(completed >= 2);
        Assert.Equal(1, peak);
    }

    [Fact]
    public async Task SendSubmitsOnEveryStreamWhenAdmissionCompletesImmediately()
    {
        const int streams = 1_000;
        var requests = CreateRequests(streams);
        var sequences = new ulong[streams];
        var now = Stopwatch.GetTimestamp();
        var end = now + Stopwatch.Frequency / 2;
        var deadline = end + Stopwatch.Frequency * 5;
        var drain = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        await Comparison
            .RunWindow<byte[]>(
                streams,
                end,
                deadline,
                "measured",
                "cell",
                requests,
                sequences,
                _ => (Task.CompletedTask, null),
                Decode,
                drain
            )
            .WaitAsync(TimeSpan.FromSeconds(5));

        var zeroStreams = sequences.Count(count => count == 0);
        Assert.True(zeroStreams == 0, $"{zeroStreams} of {streams} streams never submitted");
    }

    [Fact]
    public async Task RequestSubmitsOnEveryStreamWhenCompletedImmediately()
    {
        const int streams = 1_000;
        var requests = CreateRequests(streams);
        var sequences = new ulong[streams];
        var now = Stopwatch.GetTimestamp();
        var end = now + Stopwatch.Frequency / 2;
        var deadline = end + Stopwatch.Frequency * 5;
        var drain = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        await Comparison
            .RunWindow(
                streams,
                end,
                deadline,
                "measured",
                "cell",
                requests,
                sequences,
                bytes =>
                {
                    var req = JsonSerializer.Deserialize<global::EchoRequest>(bytes, Json)!;
                    return (Task.CompletedTask, (Task<byte[]>?)Task.FromResult(ReplyBytes(req)));
                },
                Decode,
                drain
            )
            .WaitAsync(TimeSpan.FromSeconds(5));

        var zeroStreams = sequences.Count(count => count == 0);
        Assert.True(zeroStreams == 0, $"{zeroStreams} of {streams} streams never submitted");
    }
}
