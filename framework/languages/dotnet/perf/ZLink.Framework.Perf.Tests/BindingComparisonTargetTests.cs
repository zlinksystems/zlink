using System.Collections.Concurrent;
using Systems.Zlink;
using Xunit;

namespace ZLink.Framework.Perf.Tests;

// Runs the binding target's receive loop on a real ROUTER socket in both structures: zero workers is
// receive-thread. test_target.py covers what needs a process, such as a worker failure ending it.
// These tests block and fill thread pool threads, which the other tests' short windows need.
[CollectionDefinition(nameof(BindingComparisonTargetTests), DisableParallelization = true)]
[Collection(nameof(BindingComparisonTargetTests))]
public sealed class BindingComparisonTargetTests
{
    private const int Workers = 3;
    private const string RunId = "run";
    private const string CellId = "cell";
    private const string Payload = "payload";
    private static readonly TimeSpan Expected = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan Withheld = TimeSpan.FromMilliseconds(200);

    [Theory]
    [InlineData("send", 0)]
    [InlineData("send", Workers)]
    [InlineData("request", 0)]
    [InlineData("request", Workers)]
    public async Task EveryMessageIsHandledExactlyOnce(string mode, int workers)
    {
        const int streams = 4;
        const int perStream = 2_000;
        var handled = new ConcurrentBag<(string Phase, int Stream, string Sequence)>();
        await using var target = new Target(
            mode,
            workers,
            (received, handle) =>
            {
                var request = Comparison.Decode<global::EchoRequest>(received.Parts.Single());
                // Each thread takes a different time.
                Thread.SpinWait(100 * (Environment.CurrentManagedThreadId % 8));
                handle();
                handled.Add((request.Phase, request.ClientId, request.Sequence));
            }
        );
        await target.Control($"!start {RunId} {streams}").WaitAsync(Expected);
        var issued = new List<(string, int, string)>();
        foreach (var (phase, barrier) in new[] { ("warmup", "!reset"), ("measured", "!stop") })
        {
            var replies = new List<Task>();
            for (int sequence = 1; sequence <= perStream; sequence++)
            for (int stream = 0; stream < streams; stream++)
            {
                issued.Add((phase, stream, sequence.ToString()));
                replies.Add(target.Send(phase, stream, sequence));
            }
            await target.Control($"{barrier} {issued.Count}").WaitAsync(Expected);
            await Task.WhenAll(replies).WaitAsync(Expected);
        }

        var (total, measured) = await target.Served.WaitAsync(Expected);
        Assert.Equal(2 * streams * perStream, total);
        Assert.Equal(streams * perStream, measured);
        Assert.Equal(issued.Order(), handled.Order());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(Workers)]
    public async Task ControlIsNotAnsweredWhileAMessageIsUnhandled(int workers)
    {
        using var entered = new SemaphoreSlim(0);
        using var release = new ManualResetEventSlim();
        await using var target = new Target(
            "send",
            workers,
            (_, handle) =>
            {
                entered.Release();
                release.Wait();
                handle();
            }
        );
        try
        {
            await target.Control($"!start {RunId} 1").WaitAsync(Expected);
            await target.Send("warmup", 0, 1);
            Assert.True(await entered.WaitAsync(Expected));

            var barrier = target.Control("!reset 1");
            Assert.False(await Finishes(barrier), "The target answered before the message ended.");
            release.Set();
            await barrier.WaitAsync(Expected);
        }
        finally
        {
            release.Set();
        }
    }

    [Theory]
    [InlineData(0)]
    [InlineData(Workers)]
    public async Task ControlIsNotAnsweredUntilEverySubmittedMessageArrives(int workers)
    {
        await using var target = new Target("send", workers, (_, handle) => handle());
        await target.Control($"!start {RunId} 1").WaitAsync(Expected);
        await target.Send("warmup", 0, 1);

        var barrier = target.Control("!reset 2");
        Assert.False(await Finishes(barrier), "The target answered with one message missing.");
        await target.Send("warmup", 0, 2);
        await barrier.WaitAsync(Expected);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(Workers)]
    public async Task MoreMessagesThanTheSourceSubmittedFail(int workers)
    {
        await using var target = new Target("send", workers, (_, handle) => handle());
        await target.Control($"!start {RunId} 1").WaitAsync(Expected);
        await target.Send("warmup", 0, 1);
        await target.Send("warmup", 0, 2);
        _ = target.Control("!reset 1");

        var error = await Assert.ThrowsAsync<InvalidDataException>(() =>
            target.Served.WaitAsync(Expected)
        );
        Assert.Equal("target validated more operations than source submitted", error.Message);
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(Workers, 128 * Workers)]
    public async Task ReceivingStopsAtTheQueueLimit(int workers, int limit)
    {
        using var release = new ManualResetEventSlim();
        await using var target = new Target(
            "send",
            workers,
            (_, handle) =>
            {
                release.Wait();
                handle();
            }
        );
        try
        {
            await target.Control($"!start {RunId} 1").WaitAsync(Expected);
            int submitted = limit + 50;
            for (int sequence = 1; sequence <= submitted; sequence++)
                await target.Send("warmup", 0, sequence);

            Assert.True(
                SpinWait.SpinUntil(() => target.WorkloadReceived >= limit, Expected),
                $"received {target.WorkloadReceived} of {limit}"
            );
            await Task.Delay(Withheld);
            Assert.Equal(limit, target.WorkloadReceived);

            release.Set();
            await target.Control($"!reset {submitted}").WaitAsync(Expected);
        }
        finally
        {
            release.Set();
        }
    }

    private static async Task<bool> Finishes(Task task) =>
        await Task.WhenAny(task, Task.Delay(Withheld)) == task;

    // One target loop and the DEALER that drives it.
    private sealed class Target : IAsyncDisposable
    {
        private readonly string mode;
        private readonly IContext context = Systems.Zlink.Zlink.CreateContext();
        private readonly IRouterSocket router;
        private readonly IDealerSocket dealer;
        private readonly Task completions;
        private volatile bool closing;
        private int received;

        internal Target(string mode, int workers, Action<Received, Action> handle)
        {
            this.mode = mode;
            router = context.CreateRouterSocket();
            router.Options.ReceiveTimeout = null;
            router.Bind("tcp://127.0.0.1:*");
            dealer = context.CreateDealerSocket();
            var peer = new global::RouterPeer(router, mode, RunId, CellId, Payload);
            Served = Task.Factory.StartNew(
                () =>
                    peer.Serve(
                        message =>
                        {
                            bool ok = router.Recv(message);
                            if (message.Parts.Single().AsReadOnlySpan()[0] != (byte)'!')
                                Interlocked.Increment(ref received);
                            return ok;
                        },
                        (message, ticks) => handle(message, () => peer.Handle(message, ticks)),
                        workers,
                        () => { }
                    ),
                TaskCreationOptions.LongRunning
            );
            var registered = new ManualResetEventSlim();
            completions = Task.Factory.StartNew(
                () =>
                {
                    using var poller = Systems.Zlink.Zlink.CreatePoller();
                    poller.Add(dealer, PollEventFlags.PollCompletion, 0);
                    registered.Set();
                    var events = new PollEvent[1];
                    while (!closing)
                        poller.Wait(events, TimeSpan.FromMilliseconds(10));
                },
                TaskCreationOptions.LongRunning
            );
            registered.Wait();
            dealer.Connect(router.Options.LastEndpoint!);
        }

        internal Task<(long Total, long Measured)> Served { get; }

        internal int WorkloadReceived => Volatile.Read(ref received);

        internal async Task Control(string command) =>
            Assert.Equal("OK", await Request(Message.From(command), part => part.GetString()));

        internal Task Send(string phase, int stream, int sequence)
        {
            var identity = Comparison.Identity(RunId, CellId, phase, stream, (ulong)sequence);
            var message = Comparison.Encode(
                new global::EchoRequest(identity, "1", "clock", null, null, Payload)
            );
            return mode == "request"
                ? Request(message, Comparison.Decode<global::EchoReply>)
                : Submit(message);
        }

        private async Task Submit(Message message)
        {
            using (message)
                await dealer.Send().Message(message).Async().Admitted;
        }

        private async Task<T> Request<T>(Message message, Func<Message, T> decode)
        {
            using (message)
            {
                var parts = await dealer.Request().Message(message).Timeout(Expected).Async().Reply;
                using var part = parts.Single();
                return decode(part);
            }
        }

        public async ValueTask DisposeAsync()
        {
            closing = true;
            await completions;
            // Ends a Recv that is still waiting.
            context.Shutdown();
            await ((Task)Served).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            dealer.Dispose();
            router.Dispose();
            context.Dispose();
        }
    }
}
