using Xunit;

namespace Systems.Zlink.Tests;

public sealed class test_submit_result_terminal_contract
{
    private const ulong RecordHwm = 65_536UL + 64UL;
    private const int MaxFillRecords = 32;
    private static readonly string FillerPayload =
        "submit-result-" + new string('z', 65_536);

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task immediate_admission_returns_ok_before_request_reply(
        int repetition)
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        using var server = context.CreateRouterSocket();
        using var client = context.CreateDealerSocket();
        ConnectReady(server, client, $"submit-result-ok-{repetition}");
        using var completions = new CompletionPollerDriver(client);

        using (Message payload = Message.From("send-ok"))
        {
            SendSubmission send = client.Send().Message(payload).Async();
            Assert.Equal(SubmitResult.Ok, send.Result);
            Assert.True(send.Admitted.IsCompletedSuccessfully);
            await send.Admitted;
        }
        AssertReceived(server, "send-ok");

        RequestSubmission request;
        using (Message payload = Message.From("request-ok"))
        {
            request = client.Request().Message(payload)
                .Timeout(TimeSpan.FromSeconds(30)).Async();
        }
        Assert.Equal(SubmitResult.Ok, request.Result);
        Assert.True(request.Admitted.IsCompletedSuccessfully);
        Assert.False(request.Reply.IsCompleted);

        ReplyOnce(server, "request-ok", "reply-ok");
        IReadOnlyList<Message> reply = await request.Reply.WaitAsync(
            TimeSpan.FromSeconds(5));
        try
        {
            Assert.Equal("reply-ok", Assert.Single(reply).GetString());
        }
        finally
        {
            Zlink.MultipartClose(reply);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public async Task hwm_returns_backpressured_then_admits_before_reply(
        int repetition)
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        await VerifyBackpressuredSend(repetition);
        await VerifyBackpressuredRequest(repetition);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task poll_completion_only_reports_send_admission_progress(
        int repetition)
    {
        if (!CoreTestSupport.IsNativeAvailable())
            return;

        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var server = context.CreateRouterSocket();
        using var client = context.CreateDealerSocket();
        using var poller = Zlink.CreatePoller();
        ConfigureSmallHwm(server, client);
        ConnectReady(server, client, $"poll-completion-only-hwm-{repetition}");
        poller.Add(client, PollEventFlags.PollCompletion, 1);

        SendSubmission waiting = default;
        var acceptedCount = 0;
        for (var sequence = 0; sequence < MaxFillRecords; sequence++)
        {
            using Message payload = Message.From(Payload(sequence));
            SendSubmission submission = client.Send().Message(payload).Async();
            if (submission.Result == SubmitResult.Backpressured)
            {
                waiting = submission;
                break;
            }
            Assert.Equal(SubmitResult.Ok, submission.Result);
            acceptedCount++;
        }

        Assert.True(acceptedCount > 0);
        Assert.Equal(SubmitResult.Backpressured, waiting.Result);
        Assert.False(waiting.Admitted.IsCompleted);

        for (var sequence = 0; sequence < acceptedCount; sequence++)
            AssertReceived(server, Payload(sequence));

        var events = new PollEvent[1];
        var watch = System.Diagnostics.Stopwatch.StartNew();
        int ready = poller.Wait(events, TimeSpan.FromSeconds(5));
        watch.Stop();

        Assert.Equal(1, ready);
        Assert.Equal((nuint)1, events[0].Slot);
        Assert.True((events[0].Revents & PollEventFlags.PollCompletion) != 0);
        Assert.True(waiting.Admitted.IsCompletedSuccessfully);
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(2));
        await waiting.Admitted.WaitAsync(TimeSpan.FromSeconds(5));
        AssertReceived(server, Payload(acceptedCount));
    }

    [Fact]
    public void successful_two_part_sends_reuse_native_headers_after_warmup()
    {
        using var context = Zlink.CreateContext();
        using var server = context.CreateRouterSocket();
        using var client = context.CreateDealerSocket();
        server.Options.ReceiveTimeout = TimeSpan.FromSeconds(5);
        ConnectReady(server, client, "native-header-allocation");

        RoundTrip(); // Populate both receive wrapper slots.
        RoundTrip(); // Return two transmit headers after RX has its own slots.
        const int sendCount = 32;
        long before = Message.NativeStorageAllocationCount;
        for (var i = 0; i < sendCount; i++)
            RoundTrip();
        long allocations = Message.NativeStorageAllocationCount - before;
        Assert.True(allocations == 0,
            $"Expected zero new native headers for {sendCount} two-part sends; measured {allocations}.");

        void RoundTrip()
        {
            using (Message head = Message.From("head"u8))
            using (Message tail = Message.From("tail"u8))
                client.Send().Message(head).Message(tail).Submit();

            using Received received = Received.Create();
            Assert.True(server.Recv(received));
            Assert.Equal(2, received.Parts.Count);
            Assert.Equal("head", received.Parts[0].GetString());
            Assert.Equal("tail", received.Parts[1].GetString());
        }
    }

    [Fact]
    public async Task backpressured_sends_preserve_each_inline_part()
    {
        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var server = context.CreateRouterSocket();
        using var client = context.CreateDealerSocket();
        using var poller = Zlink.CreatePoller();
        ConfigureSmallHwm(server, client);
        server.Options.ReceiveTimeout = TimeSpan.FromSeconds(5);
        ConnectReady(server, client, "inline-header-hwm");
        poller.Add(client, PollEventFlags.PollCompletion, 1);

        byte[] firstHeader = [0x12, 0x34, 0x56];
        byte[] secondHeader = [0x87, 0x65, 0x43];
        SendSubmission first = default;
        var acceptedCount = 0;
        for (; acceptedCount < MaxFillRecords; acceptedCount++)
        {
            first = SendWithHeader(client, firstHeader, acceptedCount);
            if (first.Result == SubmitResult.Backpressured)
                break;
            Assert.Equal(SubmitResult.Ok, first.Result);
        }

        Assert.True(acceptedCount > 0);
        Assert.Equal(SubmitResult.Backpressured, first.Result);
        Assert.False(first.Admitted.IsCompleted);
        SendSubmission second = SendWithHeader(client, secondHeader,
            acceptedCount + 1);
        Assert.Equal(SubmitResult.Backpressured, second.Result);
        Assert.False(first.Admitted.IsCompleted);
        Assert.False(second.Admitted.IsCompleted);

        for (var sequence = 0; sequence < acceptedCount; sequence++)
            AssertReceivedWithHeader(server, firstHeader, sequence);

        AwaitPollUntil(poller, first.Admitted);
        await first.Admitted;
        AssertReceivedWithHeader(server, firstHeader, acceptedCount);

        AwaitPollUntil(poller, second.Admitted);
        await second.Admitted;
        AssertReceivedWithHeader(server, secondHeader, acceptedCount + 1);
    }

    private static SendSubmission SendWithHeader(IDealerSocket client,
        byte[] header, int sequence)
    {
        using Message prefix = Message.From(header);
        using Message body = Message.From(Payload(sequence));
        return client.Send().Message(prefix).Message(body).Async();
    }

    private static void AssertReceivedWithHeader(IRouterSocket server,
        byte[] expectedHeader, int sequence)
    {
        using Received received = Received.Create();
        Assert.True(server.Recv(received));
        Assert.Equal(2, received.Parts.Count);
        Assert.Equal(expectedHeader, received.Parts[0].ToArray());
        Assert.Equal(Payload(sequence), received.Parts[1].GetString());
    }

    private static async Task VerifyBackpressuredSend(int repetition)
    {
        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var server = context.CreateRouterSocket();
        using var client = context.CreateDealerSocket();
        using var poller = Zlink.CreatePoller();
        ConfigureSmallHwm(server, client);
        ConnectReady(server, client, $"submit-result-send-hwm-{repetition}");
        poller.Add(client,
            PollEventFlags.PollOut | PollEventFlags.PollCompletion, 1);

        SendSubmission waiting = default;
        var acceptedCount = 0;
        for (var sequence = 0; sequence < MaxFillRecords; sequence++)
        {
            using Message payload = Message.From(Payload(sequence));
            SendSubmission submission = client.Send().Message(payload).Async();
            if (submission.Result == SubmitResult.Backpressured)
            {
                waiting = submission;
                break;
            }
            Assert.Equal(SubmitResult.Ok, submission.Result);
            Assert.True(submission.Admitted.IsCompletedSuccessfully);
            acceptedCount++;
        }

        Assert.True(acceptedCount > 0);
        Assert.Equal(SubmitResult.Backpressured, waiting.Result);
        Assert.False(waiting.Admitted.IsCompleted);
        Assert.Equal(0, poller.Wait(new PollEvent[1], TimeSpan.Zero));

        for (var sequence = 0; sequence < acceptedCount; sequence++)
            AssertReceived(server, Payload(sequence));

        AwaitPollUntil(poller, waiting.Admitted);
        await waiting.Admitted.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(SubmitResult.Backpressured, waiting.Result);
        AssertReceived(server, Payload(acceptedCount));
    }

    private static async Task VerifyBackpressuredRequest(int repetition)
    {
        using var context = Zlink.CreateContext();
        context.Options.AutoHwmEnabled = false;
        using var server = context.CreateRouterSocket();
        using var client = context.CreateDealerSocket();
        using var poller = Zlink.CreatePoller();
        ConfigureSmallHwm(server, client);
        ConnectReady(server, client,
            $"submit-result-request-hwm-{repetition}");
        poller.Add(client,
            PollEventFlags.PollOut | PollEventFlags.PollCompletion, 1);

        var admitted = new List<RequestSubmission>();
        RequestSubmission waiting = default;
        for (var sequence = 0; sequence < MaxFillRecords; sequence++)
        {
            using Message payload = Message.From(Payload(sequence));
            RequestSubmission submission = client.Request().Message(payload)
                .Timeout(TimeSpan.FromSeconds(30)).Async();
            if (submission.Result == SubmitResult.Backpressured)
            {
                waiting = submission;
                break;
            }
            Assert.Equal(SubmitResult.Ok, submission.Result);
            Assert.True(submission.Admitted.IsCompletedSuccessfully);
            admitted.Add(submission);
        }

        Assert.NotEmpty(admitted);
        Assert.Equal(SubmitResult.Backpressured, waiting.Result);
        Assert.False(waiting.Admitted.IsCompleted);
        Assert.False(waiting.Reply.IsCompleted);
        Assert.Equal(0, poller.Wait(new PollEvent[1], TimeSpan.Zero));

        for (var sequence = 0; sequence < admitted.Count; sequence++)
            ReplyOnce(server, Payload(sequence), $"reply-{sequence}");

        AwaitPollUntil(poller, waiting.Admitted);
        await waiting.Admitted.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(SubmitResult.Backpressured, waiting.Result);
        Assert.False(waiting.Reply.IsCompleted);

        ReplyOnce(server, Payload(admitted.Count), "reply-waiting");
        AwaitPollUntil(poller, waiting.Reply);
        for (var sequence = 0; sequence < admitted.Count; sequence++)
        {
            IReadOnlyList<Message> reply = await admitted[sequence].Reply
                .WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                Assert.Equal($"reply-{sequence}",
                    Assert.Single(reply).GetString());
            }
            finally
            {
                Zlink.MultipartClose(reply);
            }
        }

        IReadOnlyList<Message> waitingReply = await waiting.Reply.WaitAsync(
            TimeSpan.FromSeconds(5));
        try
        {
            Assert.Equal("reply-waiting",
                Assert.Single(waitingReply).GetString());
        }
        finally
        {
            Zlink.MultipartClose(waitingReply);
        }
    }

    private static void ConnectReady(IRouterSocket server,
        IDealerSocket client, string label)
    {
        string endpoint = CoreTestSupport.NewEndpoint("inproc", label);
        server.Bind(endpoint);
        client.Connect(endpoint);
        using Message probe = Message.From("ready");
        client.Send().Message(probe).Submit();
        AssertReceived(server, "ready");
    }

    private static void ConfigureSmallHwm(IRouterSocket server,
        IDealerSocket client)
    {
        server.Options.Linger = TimeSpan.Zero;
        client.Options.Linger = TimeSpan.Zero;
        server.Options.ReceiveHighWaterMark = RecordHwm;
        client.Options.SendHighWaterMark = RecordHwm;
    }

    private static void AwaitPollUntil(IPoller poller, Task completion)
    {
        var events = new PollEvent[1];
        for (var attempt = 0; attempt < 32 && !completion.IsCompleted;
             attempt++)
        {
            Assert.Equal(1, poller.Wait(events, TimeSpan.FromSeconds(5)));
            Assert.Equal((nuint)1, events[0].Slot);
        }
        Assert.True(completion.IsCompleted);
    }

    private static void ReplyOnce(IRouterSocket server, string expected,
        string reply)
    {
        using Received received = Received.Create();
        Assert.True(server.Recv(received));
        Assert.Equal(expected,
            received.SinglePartOrThrow().GetString());
        using Message payload = Message.From(reply);
        received.Reply().Message(payload).Submit();
    }

    private static void AssertReceived(IRouterSocket server, string expected)
    {
        using Received received = Received.Create();
        Assert.True(server.Recv(received));
        Assert.Equal(expected,
            received.SinglePartOrThrow().GetString());
    }

    private static string Payload(int sequence) =>
        FillerPayload + $"-{sequence:D2}";
}
