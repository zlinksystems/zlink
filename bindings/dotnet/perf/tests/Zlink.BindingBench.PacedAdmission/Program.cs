// SPDX-License-Identifier: MPL-2.0

using Systems.Zlink;
using static PerfRunner;

if (args.Length != 0)
    return await DrainFenceCheck.Run(args[0], args.Length > 1 && args[1] != "timeouts",
        checkTimeouts: args is [_, "timeouts"]);

foreach (string pattern in new[]
{
    "DEALER_ROUTER_REQREP", "ROUTER_ROUTER_REQREP",
    "DEALER_ROUTER_SENDSEND", "ROUTER_ROUTER_SENDSEND",
})
{
    Require(await DrainFenceCheck.Run(pattern, false) == 0, $"{pattern} control failed");
    Require(await DrainFenceCheck.Run(pattern, true) == 0, $"{pattern} delayed fence failed");
    if (pattern.EndsWith("_REQREP", StringComparison.Ordinal))
        Require(await DrainFenceCheck.Run(pattern, false, checkTimeouts: true) == 0,
            $"{pattern} phase timeout check failed");
}

CheckRotation();
CheckReplyTurn();
CheckLaggingSubscriberLatency();
CheckSchedule();
CheckLatencyResults();
RelayBurstCheck.Run();
await PubSubReceiveCheck.Run(false);
await PubSubReceiveCheck.Run(true);

const int Size = 64;
const int ExpectedHealthy = 4;
var testTimeout = TimeSpan.FromSeconds(1);
using var context = Zlink.CreateContext();
context.Options.AutoHwmEnabled = false;
using var poller = new PollManager();
using var blocked = context.CreateDealerSocket();
using var healthy = context.CreateDealerSocket();
using var blockedReceiver = context.CreateDealerSocket();
using var healthyReceiver = context.CreateDealerSocket();
Connect(blocked, blockedReceiver, "inproc://perf-paced-blocked", 128);
Connect(healthy, healthyReceiver, "inproc://perf-paced-healthy", 4_096_000);

List<ISocket> senders = [blocked, healthy];
_ = poller.PollSockets(senders, PollEventFlags.PollCompletion, 0);
using var cancelProbe = new CancellationTokenSource();
int queued = 0;
bool backpressured = false;
while (queued < 64)
{
    using Message filler = Message.Allocate(Size);
    filler.AsSpan().Clear();
    SendSubmission probe = blocked.Send().Message(filler).Async(cancelProbe.Token);
    if (probe.Result == SubmitResult.Backpressured)
    {
        backpressured = !probe.Admitted.IsCompleted;
        cancelProbe.Cancel();
        try
        {
            probe.Admitted.WaitAsync(testTimeout).GetAwaiter().GetResult();
        }
        catch (OperationCanceledException) when (cancelProbe.IsCancellationRequested)
        {
        }
        break;
    }
    queued++;
}
if (!backpressured || queued == 0)
    throw new InvalidOperationException("Could not fill the blocked sender's pipe.");

using var ready = new ManualResetEventSlim();
using var stopped = new CancellationTokenSource();
int healthyWhileBlocked = 0;
int resumed = 0;
Task receiver = Task.Factory.StartNew(() =>
{
    var received = Received.Create();
    ready.Set();
    while (healthyWhileBlocked < ExpectedHealthy && Receive(healthyReceiver, received))
        healthyWhileBlocked++;

    // The pipe stays full until the fourth healthy admission, or until
    // the test times out. Drain on timeout as well so the sender can exit.
    var blockedReceived = Received.Create();
    for (int i = 0; i < queued; i++)
        if (!Receive(blockedReceiver, blockedReceived))
            throw new InvalidOperationException("A prefilled message was lost.");
    if (Receive(blockedReceiver, blockedReceived))
        resumed = 1;
    while (!stopped.IsCancellationRequested)
    {
        if (!blockedReceiver.Recv(blockedReceived, RecvFlags.DontWait))
            Thread.Yield();
    }
}, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

ready.Wait();
var schedule = new MultiPacedSchedule(20_000);
long seq = 0;
long? acceptedAfterBlockedAttempt = null;
try
{
    PerfMultiDealerDealerClient.RunSendWindow(poller, senders,
        Size, 1, schedule, schedule.EpochNs + 250_000_000,
        () =>
        {
            // The first sender stays blocked until the healthy sender receives four messages.
            if (seq == 1)
                acceptedAfterBlockedAttempt ??= schedule.AcceptedCount;
            return false;
        }, ref seq);
}
finally
{
    stopped.Cancel();
    receiver.GetAwaiter().GetResult();
}
Require(acceptedAfterBlockedAttempt == 0,
    "The first blocked submission must leave the schedule at zero until admission.");
Console.WriteLine($"backpressured={backpressured} accepted_after_blocked_attempt={acceptedAfterBlockedAttempt} "
    + $"healthy_while_blocked={healthyWhileBlocked} "
    + $"resumed={resumed} accepted={schedule.AcceptedCount}");
return healthyWhileBlocked == ExpectedHealthy && resumed == 1
    && schedule.AcceptedCount >= ExpectedHealthy + 1 ? 0 : 1;

void Connect(IDealerSocket sender, IDealerSocket receiver, string endpoint, ulong hwm)
{
    sender.Options.Linger = TimeSpan.Zero;
    receiver.Options.Linger = TimeSpan.Zero;
    sender.Options.SendHighWaterMark = hwm;
    sender.Options.SendTimeout = testTimeout;
    receiver.Options.ReceiveHighWaterMark = hwm;
    receiver.Bind(endpoint);
    sender.Connect(endpoint);
    using Message probe = Message.Allocate(1);
    sender.Send().Message(probe).Submit();
    if (!Receive(receiver, Received.Create()))
        throw new InvalidOperationException("An inproc pair did not become ready.");
}

bool Receive(IDealerSocket socket, Received message)
    => SpinWait.SpinUntil(() => socket.Recv(message, RecvFlags.DontWait),
        testTimeout);

static void CheckRotation()
{
    var rotation = new MultiSenderRotation(3);
    for (int sender = 0; sender < 3; sender++)
    {
        for (int send = 1; send <= 64; send++)
        {
            Require(rotation.Index == sender, "rotation left the sender early");
            Require(rotation.Accepted() == (send == 64), "rotation did not yield at 64");
        }
    }

    Require(rotation.Index == 0, "rotation did not wrap");
    _ = rotation.Accepted();
    rotation.Advance();
    for (int send = 1; send < 64; send++)
        Require(!rotation.Accepted(), "rotation carried a blocked sender's count forward");
    Require(rotation.Accepted() && rotation.Index == 2, "rotation did not reset on yield");
    Console.WriteLine("PASS 1 sender rotation at 64, wrap, and blocked yield");
}

static void CheckReplyTurn()
{
    int submissions = 0;
    var turn = new MultiPacedReplyTurn(() => submissions++);
    for (int reply = 1; reply <= 129; reply++)
    {
        turn.Received();
        Require(submissions == reply / 64, "paced submission did not run at the reply boundary");
    }
    turn.BeginTurn();
    for (int i = 0; i < 63; i++)
        turn.Received();
    Require(submissions == 2, "a partial reply burst crossed a poll turn");
    turn.Received();
    Require(submissions == 3, "new poll turn did not submit after 64 replies");
    Console.WriteLine("PASS 4 paced submission on replies 64 and 128 and poll turn reset");
}

static void CheckLaggingSubscriberLatency()
{
    const ulong start = 1_500_000_000;
    const ulong end = 2_500_000_000;
    var samples = new List<double>();
    long seen = 0;
    double sum = 0;
    uint rng = 1;
    bool Record(ulong sent, ulong received)
    {
        PerfPhase phase = MultiLatencySample(sent, start - MultiSettleNs, 1)
            ? PerfPhase.Latency : PerfPhase.Warmup;
        var header = new PerfMetricHeader(0, 1, (uint)phase, 64, 1, sent);
        return PerfMultiPubSubClient.TryRecordPacedLatency(samples, ref seen, ref sum,
            128, ref rng, header, received);
    }

    Require(!Record(start - 1, end) && !Record(end, end + 1), "a send outside the window entered the sample");
    Require(Record(start, end + 1) &&
        Record(end - 1, end + 500_000_000),
        "lagging subscriber samples were rejected after the send window");
    var latency = ComputeMultiLatencyStats(samples, seen, sum);
    Require(seen == 2 && latency.mean == 750_000_001,
        "latency did not include both received samples and their queue time");
    Console.WriteLine("PASS 5 lagging subscriber contributes received latency samples");
}

static void CheckLatencyResults()
{
    var original = Console.Out;
    using var output = new StringWriter();
    try
    {
        Console.SetOut(output);
        PrintResult("DEALER_ROUTER_REQREP", "tcp", 64, 1000, 0, 0, 0, 0);
        PrintResult("PUBSUB", "tcp", 64, 1000, 0, 0, 0, 0, "paced_drain_timeout");
        PrintResult("DEALER_DEALER", "tcp", 64, 1000, 0, 0, 0, 1);
    }
    finally
    {
        Console.SetOut(original);
    }
    string report = output.ToString();
    Require(report.Contains("DEALER_ROUTER_REQREP,tcp,64,bandwidth,0.128"), report);
    foreach (string metric in new[] { "latency", "latency_p95", "latency_p99" })
    {
        Require(report.Contains($"DEALER_ROUTER_REQREP,tcp,64,{metric},invalid:no_latency_samples"), report);
        Require(report.Contains($"PUBSUB,tcp,64,{metric},invalid:paced_drain_timeout"), report);
        Require(report.Contains($"DEALER_DEALER,tcp,64,{metric},0.000000"), report);
    }
    Console.WriteLine("PASS missing samples, drain timeout precedence and measured zero");
}

static void CheckSchedule()
{
    var schedule = new MultiPacedSchedule(100);
    ulong epoch = schedule.EpochNs;
    Require(schedule.Due(epoch) && schedule.AcceptedCount == 0, "initial send missed the epoch");
    Require(schedule.Due(epoch), "an unaccepted attempt consumed the shared slot");
    schedule.Accepted(epoch);
    Require(schedule.AcceptedCount == 1, "admission did not advance the shared schedule");
    ulong next = epoch + 10_000_000;
    Require(!schedule.Due(next - 1) && schedule.Due(next), "shared interval drifted");
    Require(schedule.WaitMilliseconds(epoch + 8_000_001, next) == 1, "wait was not floored");
    Require(schedule.WaitMilliseconds(epoch + 9_000_001, next) == 0, "sub-ms wait did not recheck");
    Require(MultiPacedSchedule.MillisecondsUntil(epoch, epoch + 51_000_000) == 50,
        "wait exceeded 50 ms");
    Parallel.For(0, 256, _ => schedule.Accepted(epoch));
    Require(schedule.AcceptedCount == 257 && !schedule.Due(epoch + 2_569_999_999)
        && schedule.Due(epoch + 2_570_000_000), "concurrent admissions lost a shared slot");
    Console.WriteLine("PASS 2/3 shared epoch, concurrent admissions and wait rounding");
}

static void Require(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}
