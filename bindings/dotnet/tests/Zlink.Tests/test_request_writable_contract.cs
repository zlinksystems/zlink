using Xunit;

namespace Systems.Zlink.Tests;

/// <summary>
///     Public REQUEST regressions for payload-free DONTWAIT wait tokens.
///     Synchronization uses socket pollers; these tests contain no sleeps or
///     timer-based retry loops.
/// </summary>
public sealed class test_request_writable_contract
{
    private const ulong RecordHwm = 65_536UL + 64UL;
    private static readonly string LargePayload =
        "request" + new string('r', 65_536);

    [Fact]
    public async Task hwm_refusal_retries_same_request_after_writable()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var dealer = context.CreateDealerSocket();
        using var router = context.CreateRouterSocket();
        using var completions = Zlink.CreatePoller();
        dealer.Options.SendHighWaterMark = RecordHwm;
        router.Options.ReceiveHighWaterMark = RecordHwm;
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-writable-hwm");
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        Handshake(dealer, router);
        completions.Add(dealer,
            PollEventFlags.PollOut | PollEventFlags.PollCompletion, 1);

        using Message firstPart = Message.From(LargePayload + "-first");
        using Message retriedPart = Message.From(LargePayload + "-retry");
        Task<IReadOnlyList<Message>> first = dealer.Request()
            .Message(firstPart).Timeout(TimeSpan.FromSeconds(3)).Async().Reply;
        Task<IReadOnlyList<Message>> retried = dealer.Request()
            .Message(retriedPart).Timeout(TimeSpan.FromSeconds(3)).Async().Reply;

        using Received firstReceived = Receive(router);
        Assert.Equal(LargePayload + "-first",
            firstReceived.SinglePartOrThrow().GetString());
        Reply(router, firstReceived, "first-reply");
        WaitCompletion(completions);
        IReadOnlyList<Message> firstReply = await first.WaitAsync(
            TimeSpan.FromSeconds(3));
        Assert.Equal("first-reply", firstReply.Single().GetString());
        Zlink.MultipartClose(firstReply);

        using Received retriedReceived = Receive(router);
        Assert.Equal(LargePayload + "-retry",
            retriedReceived.SinglePartOrThrow().GetString());
        Reply(router, retriedReceived, "retry-reply");
        WaitCompletion(completions);
        IReadOnlyList<Message> retriedReply = await retried.WaitAsync(
            TimeSpan.FromSeconds(3));
        Assert.Equal("retry-reply", retriedReply.Single().GetString());
        Zlink.MultipartClose(retriedReply);
    }

    [Fact]
    public async Task competing_requests_rearm_writable_without_throwing()
    {
        _ = Zlink.Version();

        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var dealer = context.CreateDealerSocket();
        using var router = context.CreateRouterSocket();
        dealer.Options.SendHighWaterMark = RecordHwm;
        router.Options.ReceiveHighWaterMark = RecordHwm;
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-writable-competing");
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        Handshake(dealer, router);
        using var poller = Zlink.CreatePoller();
        poller.Add(dealer, PollEventFlags.PollOut | PollEventFlags.PollCompletion, 0);

        using Message occupying = Message.From(LargePayload);
        dealer.Send().Message(occupying).Submit();
        using Message firstPart = Message.From(LargePayload + "-first");
        using Message secondPart = Message.From(LargePayload + "-second");

        var backpressureExceptions = 0;
        void Observe(object? sender,
            System.Runtime.ExceptionServices.FirstChanceExceptionEventArgs args)
        {
            if (args.Exception is ZlinkSubmitException
                { Result: ZlinkSubmitException.ErrorCode.Backpressured }
                && Environment.StackTrace.Contains("CompletionOwner.SubmitRequest",
                    StringComparison.Ordinal))
                Interlocked.Increment(ref backpressureExceptions);
        }

        AppDomain.CurrentDomain.FirstChanceException += Observe;
        try
        {
            var timeout = TimeSpan.FromSeconds(3);
            var first = dealer.Request().Message(firstPart).Timeout(timeout).Async();
            var second = dealer.Request().Message(secondPart).Timeout(timeout).Async();
            Assert.Equal(SubmitResult.Backpressured, first.Result);
            Assert.Equal(SubmitResult.Backpressured, second.Result);
            var initialExceptions = Volatile.Read(ref backpressureExceptions);

            using (Received occupyingRecord = Receive(router))
                Assert.Equal(LargePayload, occupyingRecord.SinglePartOrThrow().GetString());

            var events = new PollEvent[1];
            Assert.Equal(1, poller.Wait(events, timeout));
            Assert.NotEqual(first.Admitted.IsCompletedSuccessfully,
                second.Admitted.IsCompletedSuccessfully);
            var retryExceptions = Volatile.Read(ref backpressureExceptions) - initialExceptions;

            Assert.True(poller.Remove(dealer));
            using var completions = new CompletionPollerDriver(dealer);
            var payloads = new HashSet<string>();
            for (var i = 0; i < 2; i++)
            {
                using Received request = Receive(router);
                Assert.True(payloads.Add(request.SinglePartOrThrow().GetString()));
                Reply(router, request, "reply");
            }

            foreach (var pending in new[] { first, second })
            {
                await pending.Admitted.WaitAsync(timeout);
                IReadOnlyList<Message> reply = await pending.Reply.WaitAsync(timeout);
                try
                {
                    Assert.Equal("reply", reply.Single().GetString());
                }
                finally
                {
                    Zlink.MultipartClose(reply);
                }
            }

            Assert.Contains(LargePayload + "-first", payloads);
            Assert.Contains(LargePayload + "-second", payloads);
            Assert.Equal((0, 0), (initialExceptions, retryExceptions));
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= Observe;
        }
    }

    [Fact]
    public async Task withdrawn_requests_are_never_sent_and_the_live_one_behind_them_is()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        const int withdrawn = 20;
        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var dealer = context.CreateDealerSocket();
        using var router = context.CreateRouterSocket();
        dealer.Options.SendHighWaterMark = RecordHwm;
        router.Options.ReceiveHighWaterMark = RecordHwm;
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-withdraw");
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        Handshake(dealer, router);
        // This poller owns the completions and stays idle until there is room.
        using var idle = Zlink.CreatePoller();
        idle.Add(dealer, PollEventFlags.PollCompletion, 0);

        using Message occupying = Message.From(LargePayload);
        dealer.Send().Message(occupying).Submit();
        var timeout = TimeSpan.FromSeconds(10);
        var requests = new List<RequestSubmission>();
        for (var i = 0; i <= withdrawn; i++)
        {
            using Message part = Message.From(LargePayload + "-" + i);
            requests.Add(dealer.Request().Message(part).Timeout(timeout).Async());
            Assert.Equal(SubmitResult.Backpressured, requests[i].Result);
        }
        foreach (var request in requests.Take(withdrawn))
        {
            Assert.True(request.TryWithdraw());
            Assert.False(request.TryWithdraw());
            Assert.True(request.Admitted.IsCanceled);
            Assert.True(request.Reply.IsCanceled);
        }

        // Room appears only now, and the withdrawn requests asked for it first.
        using (Received first = Receive(router))
            Assert.Equal(LargePayload, first.SinglePartOrThrow().GetString());
        Assert.True(idle.Remove(dealer));
        using var completions = new CompletionPollerDriver(dealer);
        var live = requests[withdrawn];
        await live.Admitted.WaitAsync(timeout);
        using (Received arrived = Receive(router))
        {
            Assert.Equal(LargePayload + "-" + withdrawn,
                arrived.SinglePartOrThrow().GetString());
            // It was sent, so withdrawing changes nothing and the reply arrives.
            Assert.False(live.TryWithdraw());
            Reply(router, arrived, "live-reply");
        }
        IReadOnlyList<Message> reply = await live.Reply.WaitAsync(timeout);
        Assert.Equal("live-reply", reply.Single().GetString());
        Zlink.MultipartClose(reply);
        Assert.False(live.TryWithdraw());

        using Message last = Message.From("after-withdraw");
        dealer.Send().Message(last).Submit();
        using Received next = Receive(router);
        Assert.Equal("after-withdraw", next.SinglePartOrThrow().GetString());
    }

    [Fact]
    public void withdraw_of_an_admitted_request_changes_nothing()
    {
        RequestSubmission none = default;
        Assert.False(none.TryWithdraw());
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        using var router = context.CreateRouterSocket();
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-withdraw-admitted");
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        Handshake(dealer, router);
        using var completions = new CompletionPollerDriver(dealer);
        using Message part = Message.From("admitted");
        var request = dealer.Request().Message(part)
            .Timeout(TimeSpan.FromSeconds(3)).Async();
        Assert.Equal(SubmitResult.Ok, request.Result);
        Assert.False(request.TryWithdraw());
        Assert.False(request.Reply.IsCompleted);
        using Received received = Receive(router);
        Assert.Equal("admitted", received.SinglePartOrThrow().GetString());
    }

    // Withdrawal and the retry that a WRITABLE record starts run at the same time.
    // Whichever is first, the two sides agree: withdrawn and never sent, or sent
    // and answered.
    [Fact]
    public async Task withdraw_racing_the_retry_has_one_result()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        const int rounds = 300;
        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var dealer = context.CreateDealerSocket();
        using var router = context.CreateRouterSocket();
        dealer.Options.SendHighWaterMark = RecordHwm;
        router.Options.ReceiveHighWaterMark = RecordHwm;
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-withdraw-race");
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        Handshake(dealer, router);
        using var completions = new CompletionPollerDriver(dealer);
        var timeout = TimeSpan.FromSeconds(10);
        var taken = 0;
        for (var round = 0; round < rounds; round++)
        {
            using Message occupying = Message.From(LargePayload);
            await dealer.Send().Message(occupying).Async().Admitted
                .WaitAsync(timeout);
            using Message part = Message.From(LargePayload + "-raced");
            var request = dealer.Request().Message(part).Timeout(timeout).Async();
            Assert.Equal(SubmitResult.Backpressured, request.Result);

            using (Received first = Receive(router))
                Assert.Equal(LargePayload, first.SinglePartOrThrow().GetString());
            // Shift the withdrawal over the time in which the retry runs.
            Thread.SpinWait(round * 40);
            var withdrawn = request.TryWithdraw();
            using Message marker = Message.From("marker");
            var marked = dealer.Send().Message(marker).Async();
            using Received next = Receive(router);
            var text = next.SinglePartOrThrow().GetString();
            if (withdrawn)
            {
                taken++;
                Assert.Equal("marker", text);
                Assert.True(request.Admitted.IsCanceled);
                Assert.True(request.Reply.IsCanceled);
                await marked.Admitted.WaitAsync(timeout);
                continue;
            }
            Assert.Equal(LargePayload + "-raced", text);
            Reply(router, next, "raced-reply");
            IReadOnlyList<Message> reply = await request.Reply.WaitAsync(timeout);
            Assert.Equal("raced-reply", reply.Single().GetString());
            Zlink.MultipartClose(reply);
            Assert.True(request.Admitted.IsCompletedSuccessfully);
            await marked.Admitted.WaitAsync(timeout);
            using Received last = Receive(router);
            Assert.Equal("marker", last.SinglePartOrThrow().GetString());
        }
        Assert.InRange(taken, 0, rounds);
    }

    [Fact]
    public async Task connect_before_bind_waits_for_writable_then_replies()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        using var router = context.CreateRouterSocket();
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-writable-connect-first");
        dealer.Connect(endpoint);
        using var completions = new CompletionPollerDriver(dealer);

        using Message part = Message.From("connect-before-bind");
        Task<IReadOnlyList<Message>> pending = dealer.Request()
            .Message(part).Timeout(TimeSpan.FromSeconds(3)).Async().Reply;
        Assert.False(pending.IsCompleted);

        router.Bind(endpoint);
        using Received request = Receive(router);
        Assert.Equal("connect-before-bind",
            request.SinglePartOrThrow().GetString());
        Reply(router, request, "connected-reply");

        IReadOnlyList<Message> reply = await pending.WaitAsync(
            TimeSpan.FromSeconds(3));
        Assert.Equal("connected-reply", reply.Single().GetString());
        Zlink.MultipartClose(reply);
    }

    [Fact]
    public async Task close_retires_request_wait_token_as_typed_failure()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        var dealer = context.CreateDealerSocket();
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-writable-close");
        dealer.Connect(endpoint);
        using var completions = Zlink.CreatePoller();
        completions.Add(dealer, PollEventFlags.PollCompletion, 0);

        using Message part = Message.From("close-before-admission");
        RequestSubmission pending = dealer.Request()
            .Message(part).Timeout(TimeSpan.FromSeconds(3)).Async();
        Assert.Equal(SubmitResult.Backpressured, pending.Result);
        Assert.False(pending.Admitted.IsCompleted);
        Assert.False(pending.Reply.IsCompleted);

        dealer.Dispose();
        ZlinkSubmitException admittedError = await Assert.ThrowsAsync<
            ZlinkSubmitException>(() => pending.Admitted);
        ZlinkSubmitException replyError = await Assert.ThrowsAsync<
            ZlinkSubmitException>(() => pending.Reply);
        Assert.Same(admittedError, replyError);
        Assert.Equal(ZlinkSubmitException.ErrorCode.Terminated,
            admittedError.Result);
    }

    [Fact]
    public async Task route_removal_retires_request_token_as_not_found()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var client = context.CreateRouterSocket();
        using var server = context.CreateRouterSocket();
        RoutingId clientRid = CoreTestSupport.RoutingIdUtf8(
            "request-disconnect-client");
        RoutingId serverRid = CoreTestSupport.RoutingIdUtf8(
            "request-disconnect-server");
        client.SetRoutingId(clientRid);
        server.SetRoutingId(serverRid);
        client.Options.SetConnectRoutingId(serverRid);
        client.Options.SendHighWaterMark = RecordHwm;
        server.Options.ReceiveHighWaterMark = RecordHwm;
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-writable-disconnect");
        server.Bind(endpoint);
        client.Connect(endpoint);
        Handshake(client, server, serverRid);
        using var completions = new CompletionPollerDriver(client);

        using Message admittedPart = Message.From(LargePayload + "-admitted");
        using Message waitingPart = Message.From(LargePayload + "-waiting");
        Task<IReadOnlyList<Message>> admitted = client.Request(serverRid)
            .Message(admittedPart).Timeout(TimeSpan.FromSeconds(3)).Async().Reply;
        RequestSubmission pending = client.Request(serverRid)
            .Message(waitingPart).Timeout(TimeSpan.FromSeconds(3)).Async();
        Assert.Equal(SubmitResult.Backpressured, pending.Result);
        Assert.False(pending.Admitted.IsCompleted);
        Assert.False(pending.Reply.IsCompleted);

        client.DisconnectRid(serverRid);
        ZlinkSubmitException admittedError = await Assert.ThrowsAsync<
            ZlinkSubmitException>(() => pending.Admitted.WaitAsync(
                TimeSpan.FromSeconds(3)));
        ZlinkSubmitException replyError = await Assert.ThrowsAsync<
            ZlinkSubmitException>(() => pending.Reply.WaitAsync(
                TimeSpan.FromSeconds(3)));
        Assert.Same(admittedError, replyError);
        Assert.Equal(ZlinkSubmitException.ErrorCode.NotFound,
            admittedError.Result);
        _ = admitted.ContinueWith(static task => _ = task.Exception,
            TaskScheduler.Default);
    }

    [Fact]
    public async Task route_removal_completes_admitted_request_as_not_found()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        using var client = context.CreateRouterSocket();
        using var server = context.CreateRouterSocket();
        RoutingId clientRid = CoreTestSupport.RoutingIdUtf8(
            "request-errno-not-found-client");
        RoutingId serverRid = CoreTestSupport.RoutingIdUtf8(
            "request-errno-not-found-server");
        client.SetRoutingId(clientRid);
        server.SetRoutingId(serverRid);
        client.Options.SetConnectRoutingId(serverRid);
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-errno-not-found");
        server.Bind(endpoint);
        client.Connect(endpoint);
        Handshake(client, server, serverRid);
        using var completions = new CompletionPollerDriver(client);

        using Message part = Message.From("route-removal-not-found");
        Task<IReadOnlyList<Message>> reply = client.Request(serverRid)
            .Message(part).Timeout(TimeSpan.FromSeconds(3)).Async().Reply;
        using (Received request = Receive(server))
            Assert.Equal("route-removal-not-found",
                request.SinglePartOrThrow().GetString());

        client.DisconnectRid(serverRid);
        ZlinkRequestException error = await Assert.ThrowsAsync<
            ZlinkRequestException>(() => reply.WaitAsync(
                TimeSpan.FromSeconds(3)));
        Assert.Equal(ZlinkRequestException.ErrorCode.NotFound, error.Result);
        Assert.Equal(2, error.NativeErrno);
    }

    [Fact]
    public async Task target_close_completes_admitted_request_as_not_connected()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        using var client = context.CreateRouterSocket();
        using var server = context.CreateRouterSocket();
        RoutingId clientRid = CoreTestSupport.RoutingIdUtf8(
            "request-errno-not-connected-client");
        RoutingId serverRid = CoreTestSupport.RoutingIdUtf8(
            "request-errno-not-connected-server");
        client.SetRoutingId(clientRid);
        server.SetRoutingId(serverRid);
        client.Options.SetConnectRoutingId(serverRid);
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-errno-not-connected");
        server.Bind(endpoint);
        client.Connect(endpoint);
        Handshake(client, server, serverRid);
        using var completions = new CompletionPollerDriver(client);

        using Message part = Message.From("target-close-not-connected");
        Task<IReadOnlyList<Message>> reply = client.Request(serverRid)
            .Message(part).Timeout(TimeSpan.FromSeconds(3)).Async().Reply;
        using (Received request = Receive(server))
            Assert.Equal("target-close-not-connected",
                request.SinglePartOrThrow().GetString());

        server.Dispose();
        ZlinkRequestException error = await Assert.ThrowsAsync<
            ZlinkRequestException>(() => reply.WaitAsync(
                TimeSpan.FromSeconds(3)));
        Assert.Equal(ZlinkRequestException.ErrorCode.NotConnected,
            error.Result);
        Assert.Equal(CoreTestSupport.Errno("ENOTCONN"), error.NativeErrno);
    }

    [Fact]
    public async Task send_and_request_tokens_share_the_completion_owner()
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        using var router = context.CreateRouterSocket();
        string endpoint = CoreTestSupport.NewEndpoint(
            "inproc", "request-writable-mixed");
        dealer.Connect(endpoint);
        using var completions = new CompletionPollerDriver(dealer);

        using Message sendPart = Message.From("mixed-send");
        using Message requestPart = Message.From("mixed-request");
        Task send = dealer.Send().Message(sendPart).Async().Admitted;
        Task<IReadOnlyList<Message>> request = dealer.Request()
            .Message(requestPart).Timeout(TimeSpan.FromSeconds(3)).Async().Reply;
        Assert.False(send.IsCompleted);
        Assert.False(request.IsCompleted);

        router.Bind(endpoint);
        for (var i = 0; i < 2; i++)
        {
            using Received received = Receive(router);
            string payload = received.SinglePartOrThrow().GetString();
            if (received.MessageType == ReceivedMessageType.Request)
            {
                Assert.Equal("mixed-request", payload);
                Reply(router, received, "mixed-reply");
            }
            else
            {
                Assert.Equal(ReceivedMessageType.Raw, received.MessageType);
                Assert.Equal("mixed-send", payload);
            }
        }

        await send.WaitAsync(TimeSpan.FromSeconds(3));
        IReadOnlyList<Message> reply = await request.WaitAsync(
            TimeSpan.FromSeconds(3));
        Assert.Equal("mixed-reply", reply.Single().GetString());
        Zlink.MultipartClose(reply);
    }

    private static void Handshake(IDealerSocket dealer, IRouterSocket router)
    {
        using Message part = Message.From("handshake");
        dealer.Send().Message(part).Submit();
        using Received received = Receive(router);
        Assert.Equal("handshake", received.SinglePartOrThrow().GetString());
    }

    private static void Handshake(IRouterSocket client, IRouterSocket server,
        RoutingId serverRid)
    {
        using Message part = Message.From("handshake");
        client.Send(serverRid).Message(part).Submit();
        using Received received = Receive(server);
        Assert.Equal("handshake", received.SinglePartOrThrow().GetString());
    }

    private static Received Receive(IRouterSocket router)
    {
        using var poller = Zlink.CreatePoller();
        poller.Add(router, PollEventFlags.PollIn, 1);
        var events = new PollEvent[1];
        Assert.Equal(1, poller.Wait(events, TimeSpan.FromSeconds(3)));
        var received = Received.Create();
        Assert.True(router.Recv(received, RecvFlags.DontWait));
        return received;
    }

    private static void WaitCompletion(IPoller poller)
    {
        var events = new PollEvent[1];
        Assert.Equal(1, poller.Wait(events, TimeSpan.FromSeconds(3)));
        Assert.NotEqual(PollEventFlags.None,
            events[0].Revents & PollEventFlags.PollCompletion);
    }

    private static void Reply(IRouterSocket router, Received request,
        string payload)
    {
        Assert.Equal(ReceivedMessageType.Request, request.MessageType);
        using Message reply = Message.From(payload);
        router.Reply(request.RoutingId!.Value, request.ReplyToken!)
            .Message(reply).Submit();
    }
}
