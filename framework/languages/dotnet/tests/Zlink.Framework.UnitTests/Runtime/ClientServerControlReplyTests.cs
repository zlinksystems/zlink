using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

// The listener under test waits for send room without a limit, so only a read by its peer ends
// a waiting reply. No test depends on how long a reply waits.
public sealed class ClientServerControlReplyTests
{
    private const uint ServerMaximumBytes = 4096;
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData("liveness", 1)]
    [InlineData("liveness", ZLinkClientServerControlReplyQueue.MaximumSenders - 1)]
    [InlineData("admission", 1)]
    [InlineData("rejection", 1)]
    [InlineData("oversized", 1)]
    public async Task Server_keeps_receiving_while_a_control_reply_waits(string reply, int waiting)
    {
        await using var server = new Server();
        var other = await server.ConnectAsync("other");
        var peers = new List<(Client Client, Task<IReadOnlyList<Message>> Reply)>();
        for (var index = 0; index < waiting; index++)
        {
            var client = await server.ConnectAsync($"waiting-{index}");
            if (reply == "oversized")
                await client.AdmitAsync(maximumBytes: 512);
            server.FillSendRoom(client);
            peers.Add(
                (
                    client,
                    reply switch
                    {
                        "liveness" => client.Probe(7),
                        "admission" => client.Hello("work", 1024),
                        "rejection" => client.Hello("another-channel", 1024),
                        _ => client.Envelope("work", new byte[1024]),
                    }
                )
            );
        }

        // The first answer lets the loop reach every waiting peer's record; the later ones
        // show that it goes on reading.
        for (ulong probe = 1; probe <= 3; probe++)
            Assert.Equal(probe, await other.ReadAckAsync(other.Probe(probe)));
        Assert.All(peers, peer => Assert.False(peer.Reply.IsCompleted));

        foreach (var peer in peers)
        {
            var parts = await peer.Client.ReadAsync(peer.Reply);
            switch (reply)
            {
                case "liveness":
                    Assert.True(
                        ZLinkClientServerControlProtocol.TryDecodeLivenessAck(parts, out var id)
                    );
                    Assert.Equal(7UL, id);
                    break;
                case "admission":
                    Assert.True(ZLinkClientServerControlProtocol.TryDecodeAdmission(parts, out _));
                    break;
                case "rejection":
                    Assert.True(ZLinkClientServerControlProtocol.TryDecodeReject(parts, out _));
                    break;
                default:
                    Assert.Equal(
                        ZLinkMessageKind.Error,
                        ZLinkEnvelopeCodec.DecodeHeader(parts).Kind
                    );
                    break;
            }
        }
        Assert.Empty(server.Failures.Failures);
    }

    [Fact]
    public async Task First_request_right_behind_the_admission_reply_is_answered()
    {
        var time = new HeldAdmissionTime();
        await using var server = new Server(time);
        var client = await server.ConnectAsync("client");
        await WaitUntilAsync(() => ValueTask.FromResult(time.TryHoldNextSender()));
        try
        {
            await client.AdmitAsync(maximumBytes: 1024);
            await time.Held.Task.WaitAsync(Guard);
            Assert.Equal(0, await server.Identity.GetAdmittedPeerCountAsync());

            // The dispatcher answers a request for another channel with a protocol error, so
            // the answer needs no handler.
            var parts = await client.ReadAsync(client.Envelope("another-channel", [1]));
            Assert.Equal(ZLinkMessageKind.Error, ZLinkEnvelopeCodec.DecodeHeader(parts).Kind);
        }
        finally
        {
            time.Release();
        }
        await WaitUntilAsync(async () => await server.Identity.GetAdmittedPeerCountAsync() == 1);
        Assert.Empty(server.Failures.Failures);
    }

    [Fact]
    public async Task Server_change_during_an_admission_reply_follows_the_reply()
    {
        var time = new HeldAdmissionTime();
        await using var server = new Server(time);
        var client = await server.ConnectAsync("client");
        await WaitUntilAsync(() => ValueTask.FromResult(time.TryHoldNextSender()));
        try
        {
            var admission = client.Hello("work", 1024);
            await time.Held.Task.WaitAsync(Guard);
            await server.Identity.SetWeightAsync(50);

            Assert.True(
                ZLinkClientServerControlProtocol.TryDecodeAdmission(
                    await client.ReadAsync(admission),
                    out var admitted
                )
            );
            Assert.Equal(100, admitted!.Weight);
            Assert.Null(client.Update);
        }
        finally
        {
            time.Release();
        }
        await client.ReadUntilAsync(() => client.Update is not null && client.ServerProbes != 0);
        Assert.Equal(50, client.Update!.Weight);
        Assert.Equal(1024U, client.Update.NormalizedEffectiveMaxMessageBytes);
        Assert.Empty(server.Failures.Failures);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Readmitted_peer_gets_updates_and_probes_after_the_reply_has_ended(bool sent)
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        var failures = new AuditRuntimeFailureReporter();
        var identity = CreateIdentity(TimeProvider.System, failures);
        await identity.AttachRouterAsync(router);
        // The router has no route to this peer, so every send to it is reported.
        var peer = RoutingId.From("departed-client");
        var first = await identity.BeginAdmissionAsync(peer, 1024, 1);
        await identity.ReadAdmissionAsync(first);
        await identity.AdmitPeerAsync(peer, first);
        var earlier = await identity.BeginAdmissionAsync(peer, 512, 1);
        await identity.ReadAdmissionAsync(earlier);

        Assert.Equal(
            Timeout.InfiniteTimeSpan,
            await identity.TickLivenessAsync(router, new CurrentTurn(), CancellationToken.None)
        );
        await identity.SetWeightAsync(50);
        // The bound of the latest hello applies, as after an answered one.
        Assert.Equal((true, 512U), await identity.ObserveReceivedRecordAsync(peer, 1));

        var later = await identity.BeginAdmissionAsync(peer, 256, 1);
        await identity.AbandonAdmissionAsync(peer, earlier);
        Assert.Empty(failures.Failures);

        if (sent)
        {
            await identity.ReadAdmissionAsync(later);
            await identity.SetWeightAsync(60);
            Assert.Empty(failures.Failures);
            await identity.AdmitPeerAsync(peer, later);
        }
        else
            await identity.AbandonAdmissionAsync(peer, later);

        Assert.Single(failures.Failures);
        Assert.Equal(
            (true, sent ? 256U : 1024U),
            await identity.ObserveReceivedRecordAsync(peer, 1)
        );
        await identity.TickLivenessAsync(router, new CurrentTurn(), CancellationToken.None);
        Assert.Equal(2, failures.Failures.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Admission_reply_that_ends_after_its_connection_admits_nobody(bool detached)
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        var failures = new AuditRuntimeFailureReporter();
        var identity = CreateIdentity(TimeProvider.System, failures);
        await identity.AttachRouterAsync(router);
        var peer = RoutingId.From("client");
        var admission = await identity.BeginAdmissionAsync(peer, 1024, 1);
        await identity.ReadAdmissionAsync(admission);

        if (detached)
            await identity.DetachRouterAsync(router);
        else
            await identity.RemovePeerAsync(peer);
        await identity.AdmitPeerAsync(peer, admission);

        Assert.Equal(0, await identity.GetAdmittedPeerCountAsync());
        Assert.Equal((false, 0U), await identity.ObserveReceivedRecordAsync(peer, 1));
        Assert.Empty(failures.Failures);
    }

    [Fact]
    public async Task Failed_admission_reply_is_reported_and_leaves_the_peer_unadmitted()
    {
        await using var server = new Server(sendTimeout: TimeSpan.FromMilliseconds(50));
        var client = await server.ConnectAsync("client");
        server.FillSendRoom(client);
        var admission = client.Hello("work", 1024);
        await WaitUntilAsync(() => ValueTask.FromResult(!server.Failures.Failures.IsEmpty));
        var failure = Assert.IsType<ZlinkSubmitException>(Assert.Single(server.Failures.Failures));
        Assert.Equal(ZlinkSubmitException.ErrorCode.Backpressured, failure.Result);
        Assert.Equal(0, await server.Identity.GetAdmittedPeerCountAsync());
        Assert.Equal((false, 0U), await server.Identity.ObserveReceivedRecordAsync(client.Rid, 1));
        Assert.False(admission.IsCompleted);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Stop_waits_for_the_reply_in_progress_and_drops_the_queued_ones(bool force)
    {
        var time = new HeldAdmissionTime();
        await using var server = new Server(time);
        var other = await server.ConnectAsync("other");
        var client = await server.ConnectAsync("client");
        await WaitUntilAsync(() => ValueTask.FromResult(time.TryHoldNextSender()));
        Task stopped;
        Task<IReadOnlyList<Message>>[] queued;
        try
        {
            await client.AdmitAsync(maximumBytes: 1024);
            await time.Held.Task.WaitAsync(Guard);
            queued = [client.Probe(1), client.Probe(2), client.Probe(3)];
            await server.WaitForProbesAsync(client, queued.Length, other);

            stopped = server.StopLoopAsync(force);
            Assert.NotSame(stopped, await Task.WhenAny(stopped, Task.Delay(200)));
        }
        finally
        {
            time.Release();
        }
        await stopped.WaitAsync(Guard);
        client.ReadAvailable();
        Assert.All(queued, probe => Assert.False(probe.IsCompleted));
        Assert.Equal(0, await server.Identity.GetAdmittedPeerCountAsync());
        Assert.Empty(server.Failures.Failures);
    }

    [Fact]
    public async Task Shutdown_ends_the_receive_loop()
    {
        var time = new HeldTime();
        await using var server = new Server(time);
        var client = await server.ConnectAsync("client");
        await using var loop = await HeldLoop.CreateAsync(server.Identity, time);

        await loop.HoldTickAsync(client);
        await loop.HoldPreparationAsync();
        var stopped = server.StopLoopAsync();
        loop.ReleasePreparation();
        loop.ReleaseReceiveThread();

        await stopped.WaitAsync(Guard);
        Assert.Empty(server.Failures.Failures);
    }

    [Fact]
    public async Task Shutdown_ends_the_host()
    {
        var time = new HeldTime();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.UseTestTimeProvider(time);
            options
                .AddClientServerChannel("work")
                .Server()
                .Listen(0)
                .SetBindHost("127.0.0.1")
                .SetAdvertiseHost("127.0.0.1")
                .AddRequestHandler<PingHandler, Ping, Pong>();
        });
        var host = builder.Build();
        await host.StartAsync().WaitAsync(Guard);
        var state = await host
            .Services.GetRequiredService<ZLinkFrameworkRuntime>()
            .GetStartedStateForRoutingAsync(CancellationToken.None);
        var identity = state.ClientServerServerBundles.Values.Single().ClientServerServer!;
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var client = new Client(context, identity.AdvertisedEndpoint, "client");
        await client.WaitForConnectionAsync();
        await using var loop = await HeldLoop.CreateAsync(identity, time);

        await loop.HoldTickAsync(client);
        // The latest callback of a token runs first.
        using var stopping = state.StopTokenSource.Token.Register(() =>
            loop.HoldPreparationAsync().GetAwaiter().GetResult()
        );
        var stopped = host.StopAsync();
        // The shutdown disposes the job queue after it has cancelled the token.
        await WaitUntilAsync(() => ValueTask.FromResult(IsDisposed(state.ApplicationJobQueue)));
        loop.ReleasePreparation();
        loop.ReleaseReceiveThread();

        await stopped.WaitAsync(Guard);
        var result = await host
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync();
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
        host.Dispose();
    }

    [Fact]
    public async Task Admitted_peer_is_probed()
    {
        var time = new HeldTime();
        await using var server = new Server(time);
        var other = await server.ConnectAsync("other");
        var client = await server.ConnectAsync("client");
        await using var loop = await HeldLoop.CreateAsync(server.Identity, time);

        var sender = loop.HoldSender();
        var admission = client.Hello("work", 1024);
        await sender.Reached.WaitAsync(Guard);
        var behind = client.Probe(9);
        await server.WaitForProbesAsync(client, 1, other);
        await loop.HoldTickAsync(other);
        await loop.HoldPreparationAsync();
        loop.ReleasePreparation();
        sender.Release();
        Assert.True(
            ZLinkClientServerControlProtocol.TryDecodeAdmission(
                await client.ReadAsync(admission),
                out _
            )
        );
        // The reply behind the admission shows that its sender is done with the admission.
        Assert.Equal(9UL, await client.ReadAckAsync(behind));
        loop.ReleaseReceiveThread();

        await client.ReadUntilAsync(() => client.ServerProbes != 0);
        Assert.Empty(server.Failures.Failures);
    }

    [Fact]
    public async Task Every_request_of_a_waiting_peer_is_answered()
    {
        await using var server = new Server();
        var other = await server.ConnectAsync("other");
        var client = await server.ConnectAsync("client");
        server.FillSendRoom(client);
        var first = client.Probe(1);
        var admission = client.Hello("work", 1024);
        var rejection = client.Hello("another-channel", 1024);
        var probes = Enumerable.Range(2, 8).Select(id => client.Probe((ulong)id)).ToArray();
        await server.WaitForProbesAsync(client, 1 + probes.Length, other);

        Assert.Equal(1UL, await client.ReadAckAsync(first));
        Assert.True(
            ZLinkClientServerControlProtocol.TryDecodeAdmission(
                await client.ReadAsync(admission),
                out _
            )
        );
        Assert.True(
            ZLinkClientServerControlProtocol.TryDecodeReject(
                await client.ReadAsync(rejection),
                out _
            )
        );
        for (var index = 0; index < probes.Length; index++)
            Assert.Equal((ulong)index + 2, await client.ReadAckAsync(probes[index]));
        Assert.Empty(server.Failures.Failures);
    }

    [Fact]
    public async Task Waiting_peer_keeps_a_bounded_number_of_acks_without_a_token()
    {
        const int probes = 50;
        await using var server = new Server();
        var other = await server.ConnectAsync("other");
        var client = await server.ConnectAsync("client");
        server.FillSendRoom(client);
        for (var probe = 1; probe <= probes; probe++)
            client.SendProbe((ulong)probe);
        await server.WaitForProbesAsync(client, probes, other);

        // The answer to a later request comes behind every ACK that is still kept.
        Assert.Equal(99UL, await client.ReadAckAsync(client.Probe(99)));
        Assert.InRange(
            client.AcksWithoutToken,
            1,
            1 + ZLinkClientServerControlReplyQueue.MaximumPendingAcksWithoutToken
        );
        Assert.Empty(server.Failures.Failures);
    }

    [Fact]
    public async Task Peer_past_the_reply_bound_is_disconnected_and_its_requests_end()
    {
        // Core keeps at most this many unanswered requests for one ROUTER and then stops
        // reading it.
        const int openRequests = 65_536;
        const int perPeer = ZLinkClientServerControlReplyQueue.MaximumPendingPerPeer + 2;
        await using var server = new Server();
        var other = await server.ConnectAsync("other");
        for (var peer = 0; peer <= openRequests / perPeer + 1; peer++)
        {
            var client = await server.ConnectAsync($"client-{peer}");
            server.FillSendRoom(client);
            for (var probe = 1; probe <= perPeer; probe++)
                _ = client.Probe((ulong)probe);
            await WaitUntilAsync(() =>
                ValueTask.FromResult(server.Failures.Failures.Count == peer + 1)
            );
            await WaitUntilAsync(() =>
                ValueTask.FromResult(server.Routes.All(route => route.RoutingId != client.Rid))
            );
            server.Drop(client);
        }
        Assert.All(
            server.Failures.Failures,
            failure =>
            {
                Assert.IsType<InvalidOperationException>(failure);
                Assert.Contains("client-", failure.Message, StringComparison.Ordinal);
            }
        );
        Assert.Equal(2UL, await other.ReadAckAsync(other.Probe(2)));
        await server.ConnectAsync("client-0");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reply_to_a_peer_that_has_gone_is_not_a_failure(bool withToken)
    {
        await using var server = new Server();
        var other = await server.ConnectAsync("other");
        var client = await server.ConnectAsync("client");
        server.FillSendRoom(client);
        if (withToken)
        {
            _ = client.Probe(1);
            _ = client.Hello("work", 1024);
            _ = client.Hello("another-channel", 1024);
            _ = client.Probe(2);
        }
        else
        {
            client.SendProbe(1);
            client.SendProbe(2);
        }
        await server.WaitForProbesAsync(client, 2, other);

        server.Disconnect(client);
        server.Drop(client);

        // The replies to one routing ID go out one at a time, so an answer to its next
        // connection shows that the earlier ones have ended.
        await server.ConnectAsync("client");
        Assert.Equal(0, await server.Identity.GetAdmittedPeerCountAsync());
        Assert.Empty(server.Failures.Failures);
    }

    [Fact]
    public async Task Liveness_reply_needs_no_application_worker_or_pool_thread()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ClientServerControlReplyTests),
                nameof(Liveness_reply_needs_no_application_worker_or_pool_thread),
                processorCount: 2
            )
        )
            return;
        await using var server = new Server();
        var client = await server.ConnectAsync("client");
        var waiting = await server.ConnectAsync("waiting");
        server.FillSendRoom(waiting);
        using var release = new ManualResetEventSlim();
        using var workers = new CountdownEvent(ZLinkProcessExecutionPool.ApplicationWorkerCount);
        var applications = Enumerable
            .Range(0, workers.InitialCount)
            .Select(_ =>
                ZLinkProcessExecutionPool.CreateApplicationSource(
                    _ =>
                    {
                        workers.Signal();
                        release.Wait();
                        return ValueTask.CompletedTask;
                    },
                    static _ => { }
                )
            )
            .ToArray();
        ThreadPool.GetMinThreads(out var threads, out var completionThreads);
        ThreadPool.GetMaxThreads(out var maximumThreads, out _);
        Assert.True(ThreadPool.SetMaxThreads(threads, completionThreads));
        try
        {
            foreach (var application in applications)
                application.Signal();
            Assert.True(workers.Wait(Guard));
            for (var index = 0; index < threads * 4; index++)
                ThreadPool.UnsafeQueueUserWorkItem(static gate => gate.Wait(), release, false);
            var started = Stopwatch.GetTimestamp();
            while (
                ThreadPool.PendingWorkItemCount < threads
                && Stopwatch.GetElapsedTime(started) < Guard
            )
                Thread.Sleep(1);
            Assert.True(ThreadPool.PendingWorkItemCount >= threads);

            // The reply to the waiting peer takes the sender that already runs, so the next
            // one needs another sender. This thread reads the answer itself: an await here
            // would need the pool.
            _ = waiting.Probe(1);
            started = Stopwatch.GetTimestamp();
            while (
                server.Identity.ReceivedLivenessProbeCount == waiting.ProbesBefore
                && Stopwatch.GetElapsedTime(started) < Guard
            )
                Thread.Sleep(1);
            var ack = client.Probe(5);
            started = Stopwatch.GetTimestamp();
            while (!ack.IsCompleted && Stopwatch.GetElapsedTime(started) < Guard)
                client.ReadAvailable();
            Assert.True(ack.IsCompletedSuccessfully);
        }
        finally
        {
            release.Set();
            ThreadPool.SetMaxThreads(maximumThreads, completionThreads);
            foreach (var application in applications)
                await application.DisposeAsync();
        }
    }

    private static ZLinkClientServerServerIdentity CreateIdentity(
        TimeProvider time,
        AuditRuntimeFailureReporter failures
    ) =>
        new(
            "work",
            RoutingId.From("control-reply-server"),
            1,
            "plaintext",
            100,
            ServerMaximumBytes,
            "tcp://127.0.0.1:1",
            time,
            failures
        );

    private static bool IsDisposed(ZLinkApplicationJobQueue jobs)
    {
        try
        {
            _ = jobs.TryReserveBatch(0);
            return false;
        }
        catch (ObjectDisposedException)
        {
            return true;
        }
    }

    private static async Task WaitUntilAsync(Func<ValueTask<bool>> condition)
    {
        using var guard = new CancellationTokenSource(Guard);
        while (!await condition())
            await Task.Delay(1, guard.Token);
    }

    // The production receive loop on its own ROUTER, with room for a few records per peer.
    private sealed class Server : IAsyncDisposable
    {
        private readonly IContext _context = Systems.Zlink.Zlink.CreateContext();
        private readonly IRouterSocket _router;
        private readonly string _endpoint = $"inproc://control-reply-{Guid.NewGuid():N}";
        private readonly CancellationTokenSource _stop = new();
        private readonly CancellationTokenSource _forceStop = new();
        private readonly ZLinkApplicationJobQueue _jobs = new(
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                int.MaxValue,
                1
            )
        );
        private readonly List<Client> _clients = [];
        private readonly Task _running;

        internal readonly AuditRuntimeFailureReporter Failures = new();
        internal readonly ZLinkClientServerServerIdentity Identity;

        internal Server(TimeProvider? time = null, TimeSpan? sendTimeout = null)
        {
            _context.Options.AutoHwmEnabled = false;
            _router = _context.CreateRouterSocket();
            _router.Options.SendHighWaterMark = 1;
            _router.Options.SendTimeout = sendTimeout;
            _router.Options.Linger = TimeSpan.Zero;
            _router.Bind(_endpoint);
            Identity = CreateIdentity(time ?? TimeProvider.System, Failures);
            _running = new ZLinkChannelReceiveLoop(
                null!,
                new ZLinkClientServerDispatcher(
                    null!,
                    null!,
                    new ZLinkCodecRegistryBuilder(),
                    static () => false
                )
            )
                .RunClientServerLoop(
                    "work",
                    _router,
                    Identity,
                    _jobs,
                    Failures,
                    _stop.Token,
                    _forceStop.Token
                )
                .AsTask();
        }

        internal async Task<Client> ConnectAsync(string name)
        {
            var client = new Client(_context, _endpoint, name);
            _clients.Add(client);
            Assert.Equal(1UL, await client.ReadAckAsync(client.Probe(1)));
            client.ProbesBefore = Identity.ReceivedLivenessProbeCount;
            return client;
        }

        internal void FillSendRoom(Client client)
        {
            for (var index = 0; index < 64; index++)
            {
                using var filler = Message.From(new byte[] { 1 });
                var sent = _router.Send(client.Rid).Message(filler).Async(_stop.Token);
                if (sent.Result == SubmitResult.Backpressured)
                    return;
                Assert.Equal(SubmitResult.Ok, sent.Result);
            }
            Assert.Fail("The send high-water mark was not reached.");
        }

        internal IReadOnlyList<RouterRoute> Routes => _router.RoutesSnapshot();

        internal void Disconnect(Client client) => _router.DisconnectRid(client.Rid);

        internal void Drop(Client client)
        {
            _clients.Remove(client);
            client.Dispose();
        }

        // The answer to the other peer shows that the loop is done with the probes before it.
        internal async Task WaitForProbesAsync(Client client, int count, Client other)
        {
            await WaitUntilAsync(() =>
                ValueTask.FromResult(
                    Identity.ReceivedLivenessProbeCount == client.ProbesBefore + count
                )
            );
            Assert.Equal(1000UL, await other.ReadAckAsync(other.Probe(1000)));
        }

        internal Task StopLoopAsync(bool force = false)
        {
            if (force)
                _forceStop.Cancel();
            _stop.Cancel();
            return _running;
        }

        public async ValueTask DisposeAsync()
        {
            var stopped = StopLoopAsync();
            var started = Stopwatch.GetTimestamp();
            // A failed assertion can leave a reply waiting for its peer.
            while (!stopped.IsCompleted)
            {
                if (Stopwatch.GetElapsedTime(started) > Guard)
                    throw new TimeoutException("The receive loop has not ended.");
                foreach (var client in _clients)
                    client.ReadAvailable();
                await Task.Delay(1);
            }
            await stopped;
            foreach (var client in _clients)
                client.Dispose();
            _jobs.Dispose();
            _router.Dispose();
            _context.Dispose();
            _stop.Dispose();
            _forceStop.Dispose();
        }
    }

    // A raw DEALER that reads only when a test asks it to.
    private sealed class Client : IDisposable
    {
        private readonly IDealerSocket _dealer;
        private readonly IPoller _poller = Systems.Zlink.Zlink.CreatePoller();
        private readonly PollEvent[] _events = new PollEvent[1];
        private readonly Received _received = Received.Create();
        internal long ProbesBefore;

        internal Client(IContext context, string endpoint, string name)
        {
            Rid = RoutingId.From(name);
            _dealer = context.CreateDealerSocket();
            _dealer.Options.ReceiveHighWaterMark = 1;
            _dealer.Options.SendHighWaterMark = 1 << 20;
            _dealer.Options.Linger = TimeSpan.Zero;
            _dealer.SetRoutingId(Rid);
            _poller.Add(_dealer, PollEventFlags.PollIn | PollEventFlags.PollCompletion, 1);
            _dealer.Connect(endpoint);
        }

        // An inproc connection is ready at once.
        internal async Task WaitForConnectionAsync()
        {
            using var monitor = _dealer.MonitorOpen(SocketEvent.ConnectionReady);
            await WaitUntilAsync(() => ValueTask.FromResult(monitor.Status().IsReady));
        }

        internal RoutingId Rid { get; }
        internal ZLinkClientServerControlProtocol.Admission? Update { get; private set; }
        internal int ServerProbes { get; private set; }
        internal int AcksWithoutToken { get; private set; }

        internal Task<IReadOnlyList<Message>> Probe(ulong probeId) =>
            Request(ZLinkClientServerControlProtocol.EncodeLivenessProbe(probeId));

        internal void SendProbe(ulong probeId)
        {
            using var probe = ZLinkClientServerControlProtocol.EncodeLivenessProbe(probeId);
            _dealer.Send().Message(probe).Submit();
        }

        internal Task<IReadOnlyList<Message>> Hello(string channelName, uint maximumBytes) =>
            Request(
                ZLinkClientServerControlProtocol.EncodeHello(
                    new ZLinkClientServerControlProtocol.Hello(
                        channelName,
                        "plaintext",
                        maximumBytes
                    )
                )
            );

        internal Task<IReadOnlyList<Message>> Envelope(string channelName, byte[] body) =>
            Request([
                .. ZLinkEnvelopeCodec.EncodeRawBodyParts(
                    new ZLinkEnvelopeHeader(
                        ZLinkMessageKind.Request,
                        channelName,
                        "message",
                        ZLinkEnvelopeCodec.DefaultContentType,
                        "request-1",
                        null,
                        null,
                        null,
                        null
                    ),
                    Message.From(body)
                ),
            ]);

        internal async Task AdmitAsync(uint maximumBytes) =>
            Assert.True(
                ZLinkClientServerControlProtocol.TryDecodeAdmission(
                    await ReadAsync(Hello("work", maximumBytes)),
                    out _
                )
            );

        internal async Task<IReadOnlyList<Message>> ReadAsync(Task<IReadOnlyList<Message>> reply)
        {
            await ReadUntilAsync(() => reply.IsCompleted);
            return await reply;
        }

        internal async Task<ulong> ReadAckAsync(Task<IReadOnlyList<Message>> reply)
        {
            Assert.True(
                ZLinkClientServerControlProtocol.TryDecodeLivenessAck(
                    await ReadAsync(reply),
                    out var probeId
                )
            );
            return probeId;
        }

        internal async Task ReadUntilAsync(Func<bool> condition)
        {
            using var guard = new CancellationTokenSource(Guard);
            while (!condition())
            {
                guard.Token.ThrowIfCancellationRequested();
                ReadAvailable();
                await Task.Yield();
            }
        }

        internal void ReadAvailable()
        {
            _poller.Wait(_events, TimeSpan.FromMilliseconds(5));
            while (_dealer.Recv(_received, RecvFlags.DontWait))
            {
                if (
                    ZLinkClientServerControlProtocol.TryDecodeUpdate(
                        _received.Parts,
                        out var update
                    )
                )
                    Update = update;
                else if (
                    ZLinkClientServerControlProtocol.TryDecodeLivenessProbe(_received.Parts, out _)
                )
                    ServerProbes++;
                else if (
                    ZLinkClientServerControlProtocol.TryDecodeLivenessAck(_received.Parts, out _)
                )
                    AcksWithoutToken++;
            }
        }

        private Task<IReadOnlyList<Message>> Request(params Message[] parts)
        {
            try
            {
                var request = _dealer.Request().Message(parts[0]);
                foreach (var part in parts.Skip(1))
                    request = request.Message(part);
                var submitted = request.Timeout(TimeSpan.FromMinutes(1)).Async();
                Assert.Equal(SubmitResult.Ok, submitted.Result);
                return submitted.Reply;
            }
            finally
            {
                foreach (var part in parts)
                    part.Dispose();
            }
        }

        public void Dispose()
        {
            _received.Dispose();
            _poller.Dispose();
            _dealer.Dispose();
        }
    }

    // Holds the sender between the admission reply and its record: AdmitPeerAsync reads the
    // time first. The loop reads it once where it is started and then on the receive thread.
    private sealed class HeldAdmissionTime : TimeProvider
    {
        private readonly ManualResetEventSlim _release = new();
        private int _firstThread;
        private volatile int _lastThread;
        private volatile int _receiveThread;

        internal TaskCompletionSource Held { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal bool TryHoldNextSender()
        {
            if (_lastThread == _firstThread)
                return false;
            _receiveThread = _lastThread;
            return true;
        }

        internal void Release() => _release.Set();

        public override long GetTimestamp()
        {
            var thread = Environment.CurrentManagedThreadId;
            if (_receiveThread == 0)
            {
                Interlocked.CompareExchange(ref _firstThread, thread, 0);
                _lastThread = thread;
            }
            else if (thread != _receiveThread)
            {
                Held.TrySetResult();
                _release.Wait();
            }
            return base.GetTimestamp();
        }
    }

    private sealed record Ping;

    private sealed record Pong;

    private sealed class PingHandler : IZLinkRequestHandler<Ping, Pong>
    {
        public ValueTask<Pong> HandleAsync(
            Ping request,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(new Pong());
    }

    private sealed class Hold(Func<bool> isCaller)
    {
        private readonly TaskCompletionSource<int> _reached = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly ManualResetEventSlim _release = new();

        internal bool IsCaller => isCaller();

        // The managed ID of the thread on hold.
        internal Task<int> Reached => _reached.Task;

        internal void Release() => _release.Set();

        internal void Enter()
        {
            _reached.TrySetResult(Environment.CurrentManagedThreadId);
            _release.Wait(Guard);
        }
    }

    // Without an admitted peer only a liveness tick, the sender of an admission and
    // ObserveReceivedRecordAsync of an admitted peer read this clock.
    private sealed class HeldTime : TimeProvider
    {
        private readonly List<Hold> _holds = [];

        internal Hold HoldNext(Func<bool> isCaller)
        {
            var hold = new Hold(isCaller);
            lock (_holds)
                _holds.Add(hold);
            return hold;
        }

        public override long GetTimestamp()
        {
            Hold? hold;
            lock (_holds)
            {
                hold = _holds.Find(static hold => hold.IsCaller);
                if (hold is not null)
                    _holds.Remove(hold);
            }
            hold?.Enter();
            return base.GetTimestamp();
        }
    }

    // Holds a server's loop at the steps of one liveness tick.
    private sealed class HeldLoop : IAsyncDisposable
    {
        private static readonly RoutingId LaneHolder = RoutingId.From("lane-holder");
        private readonly ZLinkProcessExecutionPool.ReceiveSource _source =
            ZLinkProcessExecutionPool.CreateReceiveSource();
        private readonly ZLinkClientServerServerIdentity _identity;
        private readonly HeldTime _time;
        private readonly List<Hold> _holds = [];
        private int _receiveThread;
        private Hold? _tick;
        private Hold? _preparation;
        private Hold? _receive;
        private Task _work = Task.CompletedTask;

        private HeldLoop(ZLinkClientServerServerIdentity identity, HeldTime time)
        {
            _identity = identity;
            _time = time;
        }

        internal static async Task<HeldLoop> CreateAsync(
            ZLinkClientServerServerIdentity identity,
            HeldTime time
        )
        {
            var loop = new HeldLoop(identity, time);
            var turn = loop.HoldReceiveThread();
            loop._receiveThread = await turn.Reached.WaitAsync(Guard);
            turn.Release();
            await loop._work.WaitAsync(Guard);
            return loop;
        }

        internal Hold HoldSender() =>
            Add(
                _time.HoldNext(() =>
                    !Thread.CurrentThread.IsThreadPoolThread
                    && Environment.CurrentManagedThreadId != _receiveThread
                )
            );

        // The tick on hold follows the last message, so nothing is left to read behind it.
        internal async Task HoldTickAsync(Client client)
        {
            var expected = _identity.ReceivedLivenessProbeCount + 1;
            _tick = HoldTick();
            var ack = client.Probe(100);
            await _tick.Reached.WaitAsync(Guard);
            while (_identity.ReceivedLivenessProbeCount != expected)
            {
                var next = HoldTick();
                _tick.Release();
                _tick = next;
                await _tick.Reached.WaitAsync(Guard);
            }
            Assert.Equal(100UL, await client.ReadAckAsync(ack));

            Hold HoldTick() =>
                Add(_time.HoldNext(() => Environment.CurrentManagedThreadId == _receiveThread));
        }

        // Holds the tick's work in the state lane, and the receive thread.
        internal async Task HoldPreparationAsync()
        {
            var admission = await _identity.BeginAdmissionAsync(LaneHolder, 1024, 1);
            await _identity.ReadAdmissionAsync(admission);
            await _identity.AdmitPeerAsync(LaneHolder, admission);
            _preparation = Add(_time.HoldNext(static () => true));
            var held = Task.Run(async () =>
                await _identity.ObserveReceivedRecordAsync(LaneHolder, 1)
            );
            await _preparation.Reached.WaitAsync(Guard);
            var removed = _identity.RemovePeerAsync(LaneHolder).AsTask();
            _receive = HoldReceiveThread();
            _tick!.Release();
            await _receive.Reached.WaitAsync(Guard);
            _work = Task.WhenAll(_work, held, removed);
        }

        internal void ReleasePreparation() => _preparation!.Release();

        internal void ReleaseReceiveThread() => _receive!.Release();

        private Hold Add(Hold hold)
        {
            _holds.Add(hold);
            return hold;
        }

        private Hold HoldReceiveThread()
        {
            var hold = Add(new Hold(static () => true));
            _work = HoldAsync();
            return hold;

            async Task HoldAsync()
            {
                await _source.WaitAsync([], TimeSpan.Zero).ConfigureAwait(false);
                hold.Enter();
            }
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var hold in _holds)
                hold.Release();
            await _work.WaitAsync(Guard);
            await _source.DisposeAsync();
        }
    }

    private sealed class CurrentTurn
        : Zlink.Framework.Runtime.Backend.Contracts.IZLinkBackendSocketPoller
    {
        public ValueTask ResumeAsync() => ValueTask.CompletedTask;

        public ValueTask<Zlink.Framework.Runtime.Backend.Contracts.ZLinkBackendSocketReadiness> WaitAsync(
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
