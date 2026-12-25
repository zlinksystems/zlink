// SPDX-License-Identifier: MPL-2.0

using System.Runtime.InteropServices;
using Xunit;
using static Systems.Zlink.Tests.CompletionOwnerTestAccess;

namespace Systems.Zlink.Tests;

public sealed class CompletionRaceTests
{
    private const string Scenario = "ZLINK_DOTNET_COMPLETION_RACE";
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    // Interpose only in a child host. Real REQUEST records exercise Core's
    // multipart ownership. Synthetic retries make each native outcome exact.
    private const string Shim = """
        #include "zlink.h"
        #include <dlfcn.h>
        #include <stdlib.h>
        #include <string.h>
        #include <stdatomic.h>

        static void (*pause_at_boundary)(void);
        static int calls, closed, queued, no_data;
        static void *key;
        static atomic_int paused, destroys, busy_calls;
        static int competing_result = -2;
        int fixture_competing_result(void) { return competing_result; }
        int fixture_destroys(void) { return destroys; }
        int fixture_busy_calls(void) { return busy_calls; }
        static int mode(const char *name) {
            return strstr(getenv("ZLINK_DOTNET_COMPLETION_RACE"), name) != NULL;
        }
        void fixture_arm(void (*callback)(void)) { pause_at_boundary = callback; }
        int fixture_closed(void) { return closed; }
        int fixture_calls(void) { return calls; }
        static void boundary(void) {
            int expected = 0;
            if (atomic_compare_exchange_strong(&paused, &expected, 1)) {
                pause_at_boundary();
                atomic_store(&paused, 2);
            }
        }
        zlink_close_result_t zlink_close(void *s) {
            if (mode("busy") && atomic_load(&paused) == 1) {
                errno = EBUSY;
                return ZLINK_CLOSE_BUSY;
            }
            int result = ((__typeof__(&zlink_close))dlsym(RTLD_NEXT, "zlink_close"))(s);
            if (mode("socket-close") && !result) boundary();
            return result;
        }
        static int active(void) {
            if (!mode("wait-native") || atomic_load(&paused) != 1) return 0;
            ++busy_calls;
            errno = EBUSY;
            return 1;
        }
        int zlink_poller_size(void *p, zlink_config_result_t *error) {
            if (active()) { *error = ZLINK_CONFIG_BUSY; return -1; }
            return ((__typeof__(&zlink_poller_size))dlsym(RTLD_NEXT, "zlink_poller_size"))(p, error);
        }
        zlink_config_result_t zlink_poller_add(void *p, void *s, void *slot, short flags) {
            if (active()) return ZLINK_CONFIG_BUSY;
            if (mode("parallel-add")) boundary();
            return ((__typeof__(&zlink_poller_add))dlsym(RTLD_NEXT, "zlink_poller_add"))(p, s, slot, flags);
        }
        zlink_config_result_t zlink_poller_modify(void *p, void *s, short flags) {
            if (active()) return ZLINK_CONFIG_BUSY;
            return ((__typeof__(&zlink_poller_modify))dlsym(RTLD_NEXT, "zlink_poller_modify"))(p, s, flags);
        }
        zlink_config_result_t zlink_poller_remove(void *p, void *s) {
            if (active()) return ZLINK_CONFIG_BUSY;
            return ((__typeof__(&zlink_poller_remove))dlsym(RTLD_NEXT, "zlink_poller_remove"))(p, s);
        }
        zlink_close_result_t zlink_poller_destroy(void **p) {
            ++destroys;
            if (mode("wait-native") && atomic_load(&paused) == 1) {
                errno = EBUSY;
                return ZLINK_CLOSE_BUSY;
            }
            return ((__typeof__(&zlink_poller_destroy))dlsym(RTLD_NEXT, "zlink_poller_destroy"))(p);
        }
        int zlink_poller_wait(void *p, zlink_poller_event_t *events, int n,
                              long timeout, zlink_config_result_t *error) {
            if (active()) { *error = ZLINK_CONFIG_BUSY; return -1; }
            if (timeout > 0 && mode("wait-native")) boundary();
            int rc = ((__typeof__(&zlink_poller_wait))dlsym(RTLD_NEXT, "zlink_poller_wait"))
                (p, events, n, timeout, error);
            if (mode("wait-compete") && atomic_load(&paused) == 1)
                competing_result = rc;
            if (rc > 0 && mode("wait-")) boundary();
            return rc;
        }
        zlink_recv_result_t zlink_completion_recv(void *s, zlink_completion_t *c,
                                                  zlink_recv_flags_t flags) {
            if (mode("inline-turn") && !flags) boundary();
            if (mode("batch-fault") && closed == 2) return ZLINK_RECV_INTERNAL_ERROR;
            if (!mode("retry") && !mode("first")) {
                int rc = ((__typeof__(&zlink_completion_recv))dlsym(RTLD_NEXT, "zlink_completion_recv"))
                    (s, c, flags);
                if (rc == ZLINK_RECV_OK && mode("error")) {
                    if (c->reply_part_count != 2) abort();
                    c->request_result = ZLINK_REQUEST_NOT_FOUND;
                }
                return rc;
            }
            if (!queued) { no_data = 1; return ZLINK_RECV_NO_DATA; }
            c->kind = queued;
            queued = 0;
            c->completion_id = calls;
            c->user_context = key;
            return ZLINK_RECV_OK;
        }
        void zlink_completion_close(zlink_completion_t *c) {
            if (mode("record") || (mode("batch-") && closed == 1)) boundary();
            ((__typeof__(&zlink_completion_close))dlsym(RTLD_NEXT, "zlink_completion_close"))(c);
            ++closed;
        }
        static zlink_submit_result_t attempt(zlink_msg_t *parts, size_t n, void *ctx,
                                              zlink_completion_id_t *id, int request) {
            if (mode("nine") && n != 9) abort();
            if (++calls > (mode("first") ? 1 : 2) || !ctx || !id) abort();
            if (calls == 1) {
                key = ctx;
                if (mode("first")) boundary();
            } else {
                if (!no_data || closed != 1 || key != ctx) abort();
                if (!mode("after")) boundary();
            }
            zlink_multipart_close(parts, n);
            *id = calls;
            if ((calls == 1 && !mode("first")) || mode("token") || mode("after")) {
                queued = ZLINK_COMPLETION_WRITABLE;
                if (calls == 2) boundary();
                errno = EAGAIN;
                return ZLINK_SUBMIT_BACKPRESSURED;
            }
            if (mode("failure")) {
                *id = 0;
                errno = ENOENT;
                return ZLINK_SUBMIT_NOT_FOUND;
            }
            if (request) queued = ZLINK_COMPLETION_REQUEST;
            else *id = 0;
            return ZLINK_SUBMIT_OK;
        }
        zlink_submit_result_t zlink_send(void *s, zlink_msg_t *parts, size_t count,
            zlink_send_flags_t flags, void *ctx, zlink_completion_id_t *id) {
            if (mode("retry") || mode("first")) return attempt(parts, count, ctx, id, 0);
            return ((__typeof__(&zlink_send))dlsym(RTLD_NEXT, "zlink_send"))
                (s, parts, count, flags, ctx, id);
        }
        zlink_submit_result_t zlink_request(void *s, const zlink_routing_id_t *target,
            zlink_msg_t *parts, size_t count, zlink_send_flags_t flags, uint32_t timeout,
            void *ctx, zlink_completion_id_t *id) {
            if (mode("retry") || mode("first")) return attempt(parts, count, ctx, id, 1);
            return ((__typeof__(&zlink_request))dlsym(RTLD_NEXT, "zlink_request"))
                (s, target, parts, count, flags, timeout, ctx, id);
        }
        """;

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate void Pause();
    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate void Arm(Pause pause);
    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate int Count();

    [Theory]
    [InlineData("batch-publish")]
    [InlineData("batch-close")]
    [InlineData("batch-cancel")]
    [InlineData("batch-fault")]
    [InlineData("parallel-add")]
    [InlineData("socket-close")]
    [InlineData("first-send-ok")]
    [InlineData("first-request-ok")]
    [InlineData("retry-request-nine-ok")]
    [InlineData("retry-send-nine-ok")]
    [InlineData("record-error")]
    [InlineData("record-success")]
    [InlineData("wait-native")]
    [InlineData("wait-close")]
    [InlineData("wait-clear")]
    [InlineData("wait-compete")]
    [InlineData("retry-send-failure")]
    [InlineData("retry-request-failure")]
    [InlineData("retry-send-ok")]
    [InlineData("retry-request-ok")]
    [InlineData("retry-send-token")]
    [InlineData("retry-request-token")]
    [InlineData("retry-send-before")]
    [InlineData("retry-request-before")]
    [InlineData("retry-send-after")]
    [InlineData("retry-request-after")]
    [InlineData("retry-send-busy")]
    [InlineData("retry-request-busy")]
    public async Task Native_boundary(string scenario)
    {
        if (!OperatingSystem.IsLinux())
            return;
        if (Environment.GetEnvironmentVariable(Scenario) is not { } selected)
        {
            await InvalidWaitTokenErrnoTests.RunScenario(scenario,
                GetType(), nameof(Native_boundary), Scenario, Shim);
            return;
        }
        if (selected != scenario)
            return;
        var shim = NativeLibrary.Load(Environment.GetEnvironmentVariable("ZLINK_LIBRARY_PATH")!);
        T Export<T>(string name) where T : Delegate =>
            Marshal.GetDelegateForFunctionPointer<T>(NativeLibrary.GetExport(shim, name));
        using var entered = new ManualResetEvent(false);
        using var resume = new ManualResetEvent(false);
        Pause pause = () =>
        {
            entered.Set();
            resume.WaitOne();
        };
        try
        {
            Export<Arm>("fixture_arm")(pause);
            var closed = Export<Count>("fixture_closed");
            var calls = Export<Count>("fixture_calls");
            using var context = Zlink.CreateContext();
            using var dealer = context.CreateDealerSocket();
            using var router = context.CreateRouterSocket();
            using var poller = Zlink.CreatePoller();
            var destroys = Export<Count>("fixture_destroys");
            var busyCalls = Export<Count>("fixture_busy_calls");
            var competingResult = Export<Count>("fixture_competing_result");
            if (scenario == "parallel-add")
            {
                var first = Task.Run(() => poller.Add(dealer, PollEventFlags.PollCompletion, 19));
                try
                {
                    Assert.True(entered.WaitOne(Deadline));
                    poller.Add(router, PollEventFlags.PollCompletion, 20);
                }
                finally
                {
                    resume.Set();
                    await first.WaitAsync(Deadline);
                }
                Assert.Equal(2, poller.Size);
                Assert.True(poller.Remove(dealer));
                Assert.True(poller.Remove(router));
                Assert.Equal(0, poller.Size);
                return;
            }
            poller.Add(dealer, PollEventFlags.PollCompletion, 19);
            if (scenario.StartsWith("batch-"))
            {
                using var other = context.CreateDealerSocket();
                poller.Add(other, PollEventFlags.PollCompletion, 20);
                await VerifyBatch(scenario, poller, router, dealer, other, entered, resume, closed);
                return;
            }
            if (scenario.StartsWith("first-"))
            {
                await VerifyCancelledFirstAttempt(scenario.Contains("request"), poller, dealer,
                    entered, resume, closed);
                return;
            }
            if (scenario == "socket-close")
            {
                var closing = Task.Run(dealer.Close);
                var errors = new PollEvent[1];
                try
                {
                    Assert.True(entered.WaitOne(Deadline));
                    Assert.Equal(1, await Task.Run(() => poller.Wait(errors, Deadline)).WaitAsync(Deadline));
                    Assert.Equal((nuint)19, errors[0].Slot);
                    Assert.Equal(PollEventFlags.PollErr, errors[0].Revents);
                }
                finally
                {
                    resume.Set();
                    await closing.WaitAsync(Deadline);
                }
                Assert.Equal(0, poller.Wait(errors, TimeSpan.Zero));
                Assert.True(poller.Remove(dealer));
                return;
            }
            Assert.Equal(0, poller.Wait(new PollEvent[1], TimeSpan.Zero));
            using var cancel = new CancellationTokenSource();
            using var part = Message.From("payload");
            var owner = Owner(dealer);
            bool retry = scenario.StartsWith("retry");
            bool request = !retry || scenario.Contains("request");
            if (!retry)
            {
                string endpoint = CoreTestSupport.NewEndpoint("inproc", scenario);
                router.Bind(endpoint);
                dealer.Connect(endpoint);
                Handshake(dealer, router);
            }
            Task<IReadOnlyList<Message>>? reply = null;
            Task admitted;
            int partCount = scenario.Contains("nine") ? 9 : 1;
            if (request)
            {
                var builder = dealer.Request().Message(part);
                for (var i = 1; i < partCount; ++i)
                    builder.Message(part);
                var submission = builder.Timeout(Deadline).Async(cancel.Token);
                admitted = submission.Admitted;
                reply = submission.Reply;
            }
            else
            {
                var builder = dealer.Send().Message(part);
                for (var i = 1; i < partCount; ++i)
                    builder.Message(part);
                admitted = builder.Async(cancel.Token).Admitted;
            }
            var entry = Assert.Single(Entries(owner));
            Message[]? staging = null;
            if (retry)
            {
                staging = (Message[])Field(entry, "_retained");
                Assert.Equal(partCount, staging.Length);
            }
            else
            {
                using var received = Received.Create();
                Assert.True(router.Recv(received));
                using var a = Message.From("one");
                using var b = Message.From("two");
                received.Reply().Message(a).Message(b).Submit();
            }

            using var continuationStarted = new ManualResetEvent(false);
            using var releaseContinuation = new ManualResetEvent(false);
            var continuation = reply?.ContinueWith(_ =>
            {
                continuationStarted.Set();
                Assert.True(releaseContinuation.WaitOne(Deadline));
            }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            var events = new PollEvent[1];
            var drain = Task.Run(() => retry
                ? (int)Property(CompletionRegistrationAccess.Drain(owner, poller)!, "TotalCount")
                : poller.Wait(events, scenario == "wait-compete" ? TimeSpan.FromSeconds(1) : Deadline));
            var close = scenario.EndsWith("before") || scenario.EndsWith("after");
            bool premature = false;
            Exception? competing = null;
            int otherProgress = 0;
            var otherEvents = new PollEvent[1];
            try
            {
                Assert.True(entered.WaitOne(Deadline));
                Assert.False(drain.IsCompleted);
                if (scenario.StartsWith("wait-"))
                    competing = Record.Exception(() =>
                    {
                        if (scenario == "wait-native")
                        {
                            foreach (Action operation in new Action[]
                            {
                                () => poller.Add(router, PollEventFlags.PollIn, 20),
                                () => _ = poller.Size,
                                () => poller.Modify(dealer, PollEventFlags.PollIn),
                                () => poller.Remove(dealer),
                                () => poller.Wait(otherEvents, TimeSpan.Zero)
                            })
                            {
                                var error = Assert.Throws<ZlinkConfigException>(operation);
                                Assert.Equal(ZlinkConfigException.ErrorCode.Busy, error.Result);
                                Assert.Equal(Errno("EBusy"), error.NativeErrno);
                            }
                            foreach (Action destroy in new Action[] { poller.Close, poller.Clear })
                            {
                                var error = Assert.Throws<ZlinkCloseException>(destroy);
                                Assert.Equal(ZlinkCloseException.ErrorCode.Busy, error.Result);
                                Assert.Equal(Errno("EBusy"), error.NativeErrno);
                            }
                            Assert.Equal(2, destroys());
                            Assert.Equal(5, busyCalls());
                        }
                        else if (scenario is "wait-close" or "wait-clear")
                        {
                            if (scenario == "wait-clear")
                            {
                                poller.Clear();
                                Assert.Equal(0, poller.Size);
                            }
                            else poller.Close();
                            Assert.Equal(1, destroys());
                            Assert.True((bool)Invoke(owner, "HasPublicOwner")!);
                        }
                        else if (scenario == "wait-compete")
                        {
                            // Overlapping drives have no success guarantee.
                            // Check only that the native decision reaches us.
                            var failure = Record.Exception(() =>
                            {
                                otherProgress = poller.Wait(otherEvents, TimeSpan.Zero);
                            });
                            if (competingResult() == -1)
                                Assert.IsType<ZlinkConfigException>(failure);
                            else
                            {
                                Assert.Equal(competingResult(), otherProgress);
                                Assert.Null(failure);
                            }
                        }
                    });
                else if (retry)
                {
                    if (close) dealer.Close();
                    else if (scenario.EndsWith("busy"))
                        Assert.Equal(ZlinkCloseException.ErrorCode.Busy,
                            Assert.Throws<ZlinkCloseException>(dealer.Close).Result);
                    else cancel.Cancel();
                    premature = admitted.IsCompleted || reply?.IsCompleted == true || staging!.Any(p => p.IsEmpty);
                }
                else
                {
                    Assert.Equal(0, closed());
                    premature = scenario == "record-error" && reply!.IsCompleted;
                }
            }
            finally
            {
                resume.Set();
            }
            int progress;
            try
            {
                progress = await drain.WaitAsync(Deadline) + otherProgress;
                if (otherProgress != 0)
                    events = otherEvents;
                if (!retry)
                    Assert.True(reply!.IsCompleted);
            }
            finally
            {
                releaseContinuation.Set();
            }
            if ((premature || progress != 1) && reply?.IsCompletedSuccessfully == true)
                Zlink.MultipartClose(await reply);
            Assert.Null(competing);
            Assert.False(premature, "Task published or staging released before native return");
            Assert.Equal(1, progress);
            Assert.Equal(1, closed());
            if (!retry)
            {
                Assert.Equal((nuint)19, events[0].Slot);
                if (scenario is "wait-clear" or "wait-close")
                {
                    Assert.False((bool)Invoke(owner, "HasPublicOwner")!);
                    using var next = Zlink.CreatePoller();
                    next.Add(dealer, PollEventFlags.PollCompletion, 21);
                    poller.Close();
                    Assert.Equal(scenario == "wait-clear" ? 2 : 1, destroys());
                    Assert.True((bool)Invoke(owner, "HasPublicOwner")!);
                    Assert.True(next.Remove(dealer));
                }
                else if (scenario.StartsWith("wait-"))
                    Assert.Equal(1, poller.Size);
                if (scenario.EndsWith("error"))
                    Assert.Equal(ZlinkRequestException.ErrorCode.NotFound,
                        (await Assert.ThrowsAsync<ZlinkRequestException>(() => reply!)).Result);
                else
                {
                    var parts = await reply!.WaitAsync(Deadline);
                    try { Assert.Equal(new[] { "one", "two" }, parts.Select(p => p.GetString())); }
                    finally { Zlink.MultipartClose(parts); }
                }
                poller.Close();
            }
            else
            {
                Assert.All(staging!, p => Assert.True(p.IsEmpty));
                if (scenario.EndsWith("failure"))
                {
                    var error = await Assert.ThrowsAsync<ZlinkSubmitException>(() => admitted);
                    Assert.Equal(ZlinkSubmitException.ErrorCode.NotFound, error.Result);
                    Assert.Equal(Errno("ENoent"), error.NativeErrno);
                    if (request)
                        Assert.Same(error, await Assert.ThrowsAsync<ZlinkSubmitException>(() => reply!));
                }
                else if (close && scenario.EndsWith("after"))
                {
                    var error = await Assert.ThrowsAsync<ZlinkSubmitException>(() => admitted);
                    Assert.Equal(ZlinkSubmitException.ErrorCode.Terminated, error.Result);
                    if (request)
                        Assert.Same(error, await Assert.ThrowsAsync<ZlinkSubmitException>(() => reply!));
                }
                else if (close || scenario.EndsWith("busy"))
                {
                    await admitted.WaitAsync(Deadline);
                    if (request && close)
                        Assert.Equal(ZlinkRequestException.ErrorCode.Terminated,
                            (await Assert.ThrowsAsync<ZlinkRequestException>(() => reply!)).Result);
                    else if (request)
                    {
                        CompletionRegistrationAccess.Drain(owner, poller);
                        Assert.Empty(await reply!.WaitAsync(Deadline));
                    }
                }
                else
                {
                    // The attempt in progress decides. Core took the message
                    // (ok) or refused it again (token).
                    if (scenario.EndsWith("ok"))
                        Assert.True(admitted.IsCompletedSuccessfully);
                    else
                        Assert.True(admitted.IsCanceled);
                    if (request) Assert.True(reply!.IsCanceled);
                    CompletionRegistrationAccess.Drain(owner, poller);
                    Assert.Equal(request || scenario.EndsWith("token") ? 2 : 1, closed());
                }
                Assert.Equal(2, calls());
            }
            Assert.Empty(Entries(owner));
            if (continuation is not null)
            {
                await continuation.WaitAsync(Deadline);
                Assert.True(continuationStarted.WaitOne(TimeSpan.Zero));
            }
        }
        finally
        {
            GC.KeepAlive(pause);
            NativeLibrary.Free(shim);
        }
    }

    // The token is cancelled while Core accepts the first submit.
    private static async Task VerifyCancelledFirstAttempt(bool request, IPoller poller,
        IDealerSocket dealer, WaitHandle entered, EventWaitHandle resume, Count closed)
    {
        using var cancel = new CancellationTokenSource();
        using var part = Message.From("payload");
        var owner = Owner(dealer);
        var submitting = Task.Run(() =>
        {
            if (!request)
            {
                var sent = dealer.Send().Message(part).Async(cancel.Token);
                return (sent.Result, sent.Admitted, Reply: (Task?)null);
            }
            var asked = dealer.Request().Message(part).Timeout(Deadline).Async(cancel.Token);
            return (asked.Result, asked.Admitted, Reply: (Task?)asked.Reply);
        });
        try
        {
            Assert.True(entered.WaitOne(Deadline));
            cancel.Cancel();
            Assert.False(submitting.IsCompleted);
        }
        finally
        {
            resume.Set();
        }
        var (result, admitted, reply) = await submitting.WaitAsync(Deadline);
        Assert.Equal(SubmitResult.Ok, result);
        Assert.True(admitted.IsCompletedSuccessfully);
        if (request)
        {
            Assert.True(reply!.IsCanceled);
            CompletionRegistrationAccess.Drain(owner, poller);
            Assert.Equal(1, closed());
            Assert.True(reply.IsCanceled);
        }
        Assert.Empty(Entries(owner));
    }

    private static Task<IReadOnlyList<Message>> Echo(IDealerSocket socket, IRouterSocket router,
        string text, CancellationToken cancellation = default)
    {
        using var request = Message.From(text);
        var submission = socket.Request().Message(request).Timeout(Deadline).Async(cancellation);
        Assert.True(submission.Admitted.IsCompletedSuccessfully);
        using var received = Received.Create();
        Assert.True(router.Recv(received));
        using var tail = Message.Allocate(0);
        received.Reply().Message(received.FirstPart()).Message(tail).Submit();
        return submission.Reply;
    }

    [Fact]
    public async Task Immediately_admitted_request_exposes_a_successful_admission()
    {
        using var context = Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var dealer = context.CreateDealerSocket();
        using var poller = Zlink.CreatePoller();
        string endpoint = CoreTestSupport.NewEndpoint("inproc", "immediate-admission");
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        poller.Add(dealer, PollEventFlags.PollCompletion, 0);

        using var request = Message.From("request");
        var submission = dealer.Request().Message(request).Timeout(Deadline).Async();
        Assert.Equal(SubmitResult.Ok, submission.Result);
        Assert.True(submission.Admitted.IsCompletedSuccessfully);
        using var received = Received.Create();
        Assert.True(router.Recv(received));
        received.Reply().Message(received.FirstPart()).Submit();
        poller.Wait(new PollEvent[1], Deadline);
        foreach (var part in await submission.Reply.WaitAsync(Deadline))
            part.Dispose();
    }

    [Fact]
    public async Task Received_reply_builder_allocates_no_more_than_router_reply_builder()
    {
        using var context = Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var dealer = context.CreateDealerSocket();
        using var poller = Zlink.CreatePoller();
        string endpoint = CoreTestSupport.NewEndpoint("inproc", "reply-builder-allocation");
        router.Bind(endpoint);
        dealer.SetRoutingId(RoutingId.From(new byte[] { 1 }));
        dealer.Connect(endpoint);
        poller.Add(dealer, PollEventFlags.PollCompletion, 0);

        using var request = Message.From("request");
        var submission = dealer.Request().Message(request).Timeout(Deadline).Async();
        using var received = Received.Create();
        Assert.True(router.Recv(received));
        var route = received.RoutingId!.Value;
        var token = received.ReplyToken!;
        long routerBytes = BuilderAllocation(() => router.Reply(route, token));
        long receivedBytes = BuilderAllocation(received.Reply);

        received.Reply().Message(received.FirstPart()).Submit();
        poller.Wait(new PollEvent[1], Deadline);
        foreach (var part in await submission.Reply.WaitAsync(Deadline))
            part.Dispose();

        Assert.InRange(receivedBytes, 1, routerBytes);

        static long BuilderAllocation(Func<ReplyOperation> create)
        {
            // Warm each path before comparing builders on the running CLR.
            GC.KeepAlive(create());
            const int count = 128;
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < count; i++)
                GC.KeepAlive(create());
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }

    [Fact]
    public async Task Wait_publishes_every_reply_without_running_continuations_inline()
    {
        using var context = Zlink.CreateContext();
        using var router = context.CreateRouterSocket();
        using var first = context.CreateDealerSocket();
        using var second = context.CreateDealerSocket();
        using var poller = Zlink.CreatePoller();
        string endpoint = CoreTestSupport.NewEndpoint("inproc", "multiple-replies");
        router.Bind(endpoint);
        first.Connect(endpoint);
        second.Connect(endpoint);
        poller.Add(first, PollEventFlags.PollCompletion, 1);
        poller.Add(second, PollEventFlags.PollCompletion, 2);
        var replies = Enumerable.Range(0, 6)
            .Select(i => Echo(i % 2 == 0 ? first : second, router, i.ToString())).ToArray();
        var callbacks = replies.Select(reply => reply.ContinueWith(
            _ => Environment.CurrentManagedThreadId, CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default)).ToArray();
        // A dedicated caller cannot be reused by the pool after Wait returns.
        int pollerThread = await Task.Factory.StartNew(() =>
        {
            var events = new PollEvent[2];
            Assert.Equal(2, poller.Wait(events, Deadline));
            Assert.NotEqual(events[0].Slot, events[1].Slot);
            Assert.All(replies, reply => Assert.True(reply.IsCompletedSuccessfully));
            Assert.Equal(0, poller.Wait(events, TimeSpan.Zero));
            return Environment.CurrentManagedThreadId;
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        var threads = await Task.WhenAll(callbacks).WaitAsync(Deadline);
        Assert.All(threads, thread => Assert.NotEqual(pollerThread, thread));
        for (int i = 0; i < replies.Length; ++i)
        {
            var parts = await replies[i];
            try { Assert.Equal(i.ToString(), parts[0].GetString()); }
            finally { Zlink.MultipartClose(parts); }
        }
    }

    private static async Task VerifyBatch(string scenario, IPoller poller, IRouterSocket router,
        IDealerSocket dealer, IDealerSocket other, ManualResetEvent entered, ManualResetEvent resume,
        Count closed)
    {
        using var cancel = new CancellationTokenSource();
        string endpoint = CoreTestSupport.NewEndpoint("inproc", scenario);
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        other.Connect(endpoint);
        var replies = new[] { Echo(dealer, router, "19", cancel.Token), Echo(other, router, "20", cancel.Token) };
        var events = new PollEvent[2];
        var drain = Task.Run(() =>
        {
            if (scenario == "batch-fault")
                Assert.Throws<ZlinkRecvException>(() => poller.Wait(events, Deadline));
            else
                Assert.Equal(2, poller.Wait(events, Deadline));
            Assert.All(replies, reply => Assert.True(reply.IsCompleted));
        });

        // The first record has settled. The second still belongs to Capture.
        bool published;
        try
        {
            Assert.True(entered.WaitOne(Deadline));
            Assert.Equal(1, closed());
            published = replies.Any(reply => reply.IsCompleted);
            if (scenario == "batch-cancel")
                cancel.Cancel();
            if (scenario == "batch-close")
            {
                dealer.Close();
                other.Close();
            }
        }
        finally
        {
            resume.Set();
        }

        await drain.WaitAsync(Deadline);
        Assert.Equal(2, closed());
        Assert.Empty(Entries(Owner(dealer)));
        Assert.Empty(Entries(Owner(other)));
        for (int i = 0; i < replies.Length; ++i)
        {
            var reply = replies[i];
            if (events[0].Slot != (nuint)(19 + i) && scenario == "batch-cancel")
                Assert.True(reply.IsCanceled);
            else if (events[0].Slot != (nuint)(19 + i) && scenario == "batch-close")
                Assert.Equal(ZlinkRequestException.ErrorCode.Terminated,
                    (await Assert.ThrowsAsync<ZlinkRequestException>(() => reply)).Result);
            else
            {
                var parts = await reply;
                try
                {
                    Assert.Equal(2, parts.Count);
                    Assert.Equal((19 + i).ToString(), parts[0].GetString());
                    Assert.Equal(0, parts[1].Size);
                }
                finally { Zlink.MultipartClose(parts); }
            }
        }
        if (scenario == "batch-publish")
            Assert.False(published, "A reply was published before the last socket drained");
    }

    private static void Handshake(IDealerSocket dealer, IRouterSocket router)
    {
        using var message = Message.From("ready");
        dealer.Send().Message(message).Submit();
        using var received = Received.Create();
        Assert.True(router.Recv(received));
    }

    [Fact]
    public async Task Shutdown_only_ends_waiters_of_the_terminated_context()
    {
        using var ended = Zlink.CreateContext();
        using var live = Zlink.CreateContext();
        using var unconnected = ended.CreateDealerSocket();
        using var first = ended.CreateDealerSocket();
        using var peer = ended.CreateRouterSocket();
        using var second = live.CreateDealerSocket();
        using var other = live.CreateRouterSocket();
        using var poller = Zlink.CreatePoller();
        var endpoint = CoreTestSupport.NewEndpoint("inproc", "mixed-termination");
        unconnected.Connect(endpoint + "-absent");
        peer.Bind(endpoint);
        first.Connect(endpoint);
        other.Bind(endpoint);
        second.Connect(endpoint);
        Handshake(first, peer);
        Handshake(second, other);
        poller.Add(first, PollEventFlags.PollCompletion, 1);
        poller.Add(unconnected, PollEventFlags.PollCompletion, 2);
        poller.Add(second, PollEventFlags.PollCompletion, 3);
        using var a = Message.From("first");
        using var b = Message.From("second");
        using var c = Message.From("unconnected");
        var admission = unconnected.Request().Message(c).Timeout(Deadline).Async();
        var pending = first.Request().Message(a).Timeout(Deadline).Async();
        var healthy = second.Request().Message(b).Timeout(Deadline).Async();
        Assert.False(admission.Admitted.IsCompleted);
        Assert.True(pending.Admitted.IsCompletedSuccessfully);
        using var received = Received.Create();
        Assert.True(other.Recv(received));
        using var shutdown = new Barrier(2);
        var stop = Task.Run(() =>
        {
            Assert.True(shutdown.SignalAndWait(Deadline));
            ended.Shutdown();
        });
        Assert.True(shutdown.SignalAndWait(Deadline));
        var events = new PollEvent[3];
        var error = Assert.ThrowsAny<ZlinkException>(() => poller.Wait(events, Deadline));
        await stop.WaitAsync(Deadline);
        Assert.Equal(Errno("Eterm"), error.NativeErrno);
        Assert.Equal(ZlinkRequestException.ErrorCode.Terminated,
            (await Assert.ThrowsAsync<ZlinkRequestException>(() => pending.Reply)).Result);
        var failure = await Assert.ThrowsAsync<ZlinkSubmitException>(() => admission.Admitted);
        Assert.Equal(ZlinkSubmitException.ErrorCode.Terminated, failure.Result);
        Assert.Same(failure, await Assert.ThrowsAsync<ZlinkSubmitException>(() => admission.Reply));
        Assert.Empty(Entries(Owner(first)));
        Assert.Empty(Entries(Owner(unconnected)));
        Assert.True(poller.Remove(first));
        Assert.True(poller.Remove(unconnected));
        Assert.False(healthy.Reply.IsCompleted);
        using var response = Message.From("live");
        received.Reply().Message(response).Submit();
        Assert.Equal(1, poller.Wait(events, Deadline));
        Assert.Equal((nuint)3, events[0].Slot);
        var parts = await healthy.Reply.WaitAsync(Deadline);
        try { Assert.Equal("live", Assert.Single(parts).GetString()); }
        finally { Zlink.MultipartClose(parts); }
        Assert.Empty(Entries(Owner(second)));
    }

    // Wait notification runs after the caller has installed its turn. It
    // observes the real WaitOne without polling the owner's private fields.
    private sealed class WaitBarrier : SynchronizationContext, IDisposable
    {
        private readonly ManualResetEvent _entered = new(false);
        internal WaitBarrier() => SetWaitNotificationRequired();
        public override int Wait(IntPtr[] handles, bool all, int timeout)
        {
            _entered.Set();
            return WaitHelper(handles, all, timeout);
        }
        internal bool Entered() => _entered.WaitOne(Deadline);
        public void Dispose() => _entered.Dispose();
    }

    [Fact]
    public async Task Inline_consumer_hands_off_at_registration_and_removal()
    {
        if (!OperatingSystem.IsLinux())
            return;
        if (Environment.GetEnvironmentVariable(Scenario) is null)
        {
            await InvalidWaitTokenErrnoTests.RunScenario("inline-turn", GetType(),
                nameof(Inline_consumer_hands_off_at_registration_and_removal), Scenario, Shim);
            return;
        }
        using var receiving = new ManualResetEvent(false);
        Pause pause = () => receiving.Set();
        var shim = NativeLibrary.Load(Environment.GetEnvironmentVariable("ZLINK_LIBRARY_PATH")!);
        Marshal.GetDelegateForFunctionPointer<Arm>(NativeLibrary.GetExport(shim, "fixture_arm"))(pause);
        try { await VerifyHandoff(receiving); }
        finally
        {
            GC.KeepAlive(pause);
            NativeLibrary.Free(shim);
        }
    }

    private static async Task VerifyHandoff(ManualResetEvent receiving)
    {
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        using var router = context.CreateRouterSocket();
        using var poller = Zlink.CreatePoller();
        var endpoint = CoreTestSupport.NewEndpoint("inproc", "inline-turn");
        router.Bind(endpoint);
        dealer.Connect(endpoint);
        Handshake(dealer, router);
        var owner = Owner(dealer);
        Task<string> Request(string text, WaitBarrier? barrier = null) => Task.Factory.StartNew(() =>
        {
            SynchronizationContext.SetSynchronizationContext(barrier);
            using var part = Message.From(text);
            var parts = dealer.Request().Message(part).Timeout(Deadline).Submit();
            try { return Assert.Single(parts).GetString(); }
            finally { Zlink.MultipartClose(parts); }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        using var first = Received.Create();
        using var second = Received.Create();
        using var third = Received.Create();
        var a = Request("a");
        Assert.True(router.Recv(first));
        Assert.True(receiving.WaitOne(Deadline));
        using var queued = new WaitBarrier();
        var b = Request("b", queued);
        Assert.True(router.Recv(second));
        Assert.True(queued.Entered());
        using var one = Message.From("one");
        first.Reply().Message(one).Submit();
        Assert.Equal("one", await a.WaitAsync(Deadline));
        poller.Add(dealer, PollEventFlags.PollCompletion, 12);
        using var two = Message.From("two");
        second.Reply().Message(two).Submit();
        var drive = Task.Run(() =>
        {
            var events = new PollEvent[1];
            while (!b.IsCompleted)
                poller.Wait(events, TimeSpan.FromMilliseconds(50));
        });
        Assert.Equal("two", await b.WaitAsync(Deadline));
        await drive.WaitAsync(Deadline);
        using var waiting = new WaitBarrier();
        var c = Request("c", waiting);
        Assert.True(router.Recv(third));
        Assert.True(waiting.Entered());
        Assert.True(poller.Remove(dealer));
        using var three = Message.From("three");
        third.Reply().Message(three).Submit();
        Assert.Equal("three", await c.WaitAsync(Deadline));
        Assert.Empty(Entries(owner));
    }

    [Fact]
    public void Already_cancelled_registration_leaves_no_entry()
    {
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        var owner = Owner(dealer);
        var entryType = owner.GetType().GetNestedType("SendCompletionEntry",
            System.Reflection.BindingFlags.NonPublic)!;
        var entry = Create(entryType, owner, null, new CancellationToken(true));
        Assert.ThrowsAny<OperationCanceledException>(() => Invoke(owner, "Register", entry));
        Assert.Empty(Entries(owner));
    }

    [Fact]
    public async Task Registered_entries_survive_middle_removal_and_close_seal()
    {
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        var owner = Owner(dealer);
        var entryType = owner.GetType().GetNestedType("SendCompletionEntry",
            System.Reflection.BindingFlags.NonPublic)!;
        object Register()
        {
            var entry = Create(entryType, owner, null, CancellationToken.None);
            Invoke(owner, "Register", entry);
            return entry;
        }

        var first = Register();
        var middle = Register();
        var head = Register();
        var last = Register();
        Invoke(owner, "Remove", middle);
        // Removing an already removed entry must not affect other entries or
        // push the slot to the free list twice.
        Invoke(owner, "Remove", middle);
        var remaining = Entries(owner);
        Assert.Equal(3, remaining.Length);
        Assert.Contains(first, remaining);
        Assert.Contains(head, remaining);
        Assert.Contains(last, remaining);
        Invoke(middle, "CompleteInitialSuccess");
        Assert.True(((Task)Property(middle, "Task")).IsCompletedSuccessfully);
        Invoke(middle, "FailLifecycle");
        Assert.True(((Task)Property(middle, "Task")).IsCompletedSuccessfully);
        using var payload = Message.From("staged");
        Invoke(head, "Arm", 91UL, new[] { payload });
        dealer.Close();
        Assert.True(payload.IsEmpty);
        Assert.Equal(ZlinkSubmitException.ErrorCode.Terminated,
            (await Assert.ThrowsAsync<ZlinkSubmitException>(() => (Task)Property(head, "Task"))).Result);
        Assert.Throws<ZlinkSubmitException>(() => Register());
        foreach (var entry in new[] { first, last })
        {
            Assert.False(((Task)Property(entry, "Task")).IsCompleted);
            Invoke(entry, "CompleteInitialSuccess");
            Assert.True(((Task)Property(entry, "Task")).IsCompletedSuccessfully);
        }
        Assert.Empty(Entries(owner));
    }
}
