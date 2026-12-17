// SPDX-License-Identifier: MPL-2.0

using System.Diagnostics;
using System.Reflection;
using System.Runtime.InteropServices;
using Xunit;
using Xunit.Abstractions;
using static Systems.Zlink.Tests.CompletionOwnerTestAccess;

namespace Systems.Zlink.Tests;

public sealed class CompletionLookupTests(ITestOutputHelper output)
{
    private const string ScenarioVariable = "ZLINK_DOTNET_COMPLETION_LOOKUP";
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    private const string ShimSource = """
        #include "zlink.h"
        #include <dlfcn.h>
        #include <stdlib.h>
        #include <string.h>

        #define MAX_QUEUE 64

        static zlink_completion_t queue[MAX_QUEUE];
        static int q_head, q_tail;
        static int close_count;
        static uint64_t next_token = 100;
        static void *last_context;
        static uint64_t last_token;

        void fixture_enqueue_reply(void *context, uint64_t token)
        {
            if (q_tail >= MAX_QUEUE)
                abort();
            zlink_completion_t *c = &queue[q_tail++];
            memset(c, 0, sizeof(*c));
            c->struct_size = sizeof(*c);
            c->kind = ZLINK_COMPLETION_REQUEST;
            c->completion_id = token;
            c->user_context = context;
            c->request_result = ZLINK_REQUEST_OK;
        }

        void *fixture_last_context(void) { return last_context; }
        uint64_t fixture_last_token(void) { return last_token; }
        int fixture_close_count(void) { return close_count; }

        zlink_submit_result_t zlink_request(void *socket, const zlink_routing_id_t *target,
            zlink_msg_t *parts, size_t count, zlink_send_flags_t flags, uint32_t timeout,
            void *context, zlink_completion_id_t *id)
        {
            if (!context || !id)
                abort();
            zlink_multipart_close(parts, count);
            last_context = context;
            last_token = next_token++;
            *id = last_token;
            return ZLINK_SUBMIT_OK;
        }

        zlink_recv_result_t zlink_completion_recv(void *socket,
            zlink_completion_t *completion, zlink_recv_flags_t flags)
        {
            if (q_head >= q_tail)
                return ZLINK_RECV_NO_DATA;
            *completion = queue[q_head++];
            return ZLINK_RECV_OK;
        }

        void zlink_completion_close(zlink_completion_t *completion)
        {
            ((__typeof__(&zlink_completion_close))dlsym(RTLD_NEXT, "zlink_completion_close"))(completion);
            ++close_count;
        }
        """;

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate void EnqueueReply(IntPtr context, ulong token);

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate IntPtr GetLastContext();

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate ulong GetLastToken();

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate int GetCloseCount();

    private static readonly BindingFlags AllInstance =
        BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;

    private static Func<IntPtr, object?> BindFind(object owner)
    {
        MethodInfo method = owner.GetType().GetMethod("Find", AllInstance)!;
        return method.CreateDelegate<Func<IntPtr, object?>>(owner);
    }

    private static void RegisterEntry(object owner, object entry) =>
        Invoke(owner, "Register", entry);

    private static object CreateRequestEntry(object owner, CancellationToken cancellation = default)
    {
        Type entryType = owner.GetType().GetNestedType("RequestCompletionEntry",
            BindingFlags.NonPublic)!;
        return Create(entryType, owner, null, 5000u, cancellation);
    }

    private static object CreateReplyCompletion(IntPtr context, ulong token,
        RequestResult result = RequestResult.Ok)
    {
        Type completionType = RuntimeType("Systems.Zlink.Runtime.Native.ZlinkCompletion");
        object completion = Activator.CreateInstance(completionType)!;
        SetField(completion, "StructSize", (uint)Marshal.SizeOf(completionType));
        SetField(completion, "Kind", CompletionKind.Request);
        SetField(completion, "CompletionId", token);
        SetField(completion, "UserContext", context);
        SetField(completion, "RequestResult", result);
        return completion;
    }

    private static void DeliverReply(object owner, IntPtr context, ulong token,
        RequestResult result = RequestResult.Ok)
    {
        object completion = CreateReplyCompletion(context, token, result);
        Invoke(owner, "Capture", completion, null);
    }

    private static double MeasureLookupNs(object owner, int outstanding)
    {
        Func<IntPtr, object?> find = BindFind(owner);
        var entries = new object[outstanding];
        var contexts = new IntPtr[outstanding];
        for (int i = 0; i < outstanding; i++)
        {
            object entry = CreateRequestEntry(owner);
            RegisterEntry(owner, entry);
            Invoke(entry, "PublishRequest", (ulong)(i + 1));
            entries[i] = entry;
            contexts[i] = (IntPtr)Property(entry, "Context");
        }

        const int lookups = 1 << 18;
        int mask = outstanding - 1;
        // Warm up Tier 1 JIT before timing.
        int warm = 0;
        for (int i = 0; i < 4096; i++)
        {
            if (find(contexts[i & mask]) is not null)
                warm++;
        }
        Assert.Equal(4096, warm);

        double bestNs = double.MaxValue;
        double ticksToNs = 1_000_000_000.0 / Stopwatch.Frequency;
        for (int round = 0; round < 5; round++)
        {
            int found = 0;
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < lookups; i++)
            {
                if (find(contexts[i & mask]) is not null)
                    found++;
            }
            long elapsedTicks = Stopwatch.GetTimestamp() - start;
            Assert.Equal(lookups, found);
            double nsPerLookup = elapsedTicks * ticksToNs / lookups;
            if (nsPerLookup < bestNs)
                bestNs = nsPerLookup;
        }

        for (int i = 0; i < outstanding; i++)
        {
            Assert.Same(entries[i], find(contexts[i]));
            Invoke(owner, "Remove", entries[i]);
            Assert.Null(find(contexts[i]));
        }
        Assert.Empty(Entries(owner));
        return bestNs;
    }

    [Fact]
    public void Lookup_cost_is_independent_of_outstanding_count()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);

        // Pre-warm both allocation and Find paths before measuring.
        _ = MeasureLookupNs(owner, 64);

        double few = MeasureLookupNs(owner, 64);
        double many = MeasureLookupNs(owner, 16384);
        double ratio = many / few;
        string summary =
            $"lookup ns: 64 outstanding {few:F1}, 16384 outstanding {many:F1}, ratio {ratio:F2}";
        output.WriteLine(summary);
        Console.WriteLine(summary);

        Assert.True(many < few * 4.0, summary);
    }

    [Fact]
    public async Task Late_and_duplicate_reply_do_not_affect_reused_slot()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);
        Func<IntPtr, object?> find = BindFind(owner);

        object first = CreateRequestEntry(owner);
        RegisterEntry(owner, first);
        IntPtr firstContext = (IntPtr)Property(first, "Context");
        Invoke(first, "PublishRequest", 11UL);
        DeliverReply(owner, firstContext, 11UL);
        Assert.Empty(await (Task<IReadOnlyList<Message>>)Property(first, "Task"));
        Assert.Null(find(firstContext));

        // The first operation released its slot; the next registration reuses it
        // with a different generation key.
        object second = CreateRequestEntry(owner);
        RegisterEntry(owner, second);
        IntPtr secondContext = (IntPtr)Property(second, "Context");
        Assert.NotEqual(firstContext, secondContext);
        Assert.Equal((long)firstContext & 0xFFFFF, (long)secondContext & 0xFFFFF);
        Assert.Same(second, find(secondContext));
        Assert.Null(find(firstContext));
        Invoke(second, "PublishRequest", 22UL);
        var secondTask = (Task<IReadOnlyList<Message>>)Property(second, "Task");

        // Two late/duplicate replies for the first operation must not finish the second.
        DeliverReply(owner, firstContext, 11UL);
        DeliverReply(owner, firstContext, 11UL);
        Assert.False(secondTask.IsCompleted);

        DeliverReply(owner, secondContext, 22UL);
        Assert.Empty(await secondTask);
        Assert.Null(find(secondContext));

        // A duplicate reply after the second operation finished is ignored by the third.
        object third = CreateRequestEntry(owner);
        RegisterEntry(owner, third);
        IntPtr thirdContext = (IntPtr)Property(third, "Context");
        Assert.NotEqual(secondContext, thirdContext);
        Invoke(third, "PublishRequest", 33UL);
        var thirdTask = (Task<IReadOnlyList<Message>>)Property(third, "Task");
        DeliverReply(owner, secondContext, 22UL);
        Assert.False(thirdTask.IsCompleted);
        DeliverReply(owner, thirdContext, 33UL);
        Assert.Empty(await thirdTask);
        Assert.Empty(Entries(owner));
    }

    [Fact]
    public async Task Many_outstanding_complete_out_of_order_with_duplicates_and_reuse()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);

        const int count = 300;
        var entries = new object[count];
        var contexts = new IntPtr[count];
        var tasks = new Task<IReadOnlyList<Message>>[count];
        for (int i = 0; i < count; i++)
        {
            object entry = CreateRequestEntry(owner);
            RegisterEntry(owner, entry);
            Invoke(entry, "PublishRequest", (ulong)(i + 1));
            entries[i] = entry;
            contexts[i] = (IntPtr)Property(entry, "Context");
            tasks[i] = (Task<IReadOnlyList<Message>>)Property(entry, "Task");
        }

        for (int round = 0; round < 3; round++)
        {
            for (int i = round; i < count; i += 3)
            {
                DeliverReply(owner, contexts[i], (ulong)(i + 1));
                DeliverReply(owner, contexts[i], (ulong)(i + 1));
            }
            for (int i = 0; i < count; i++)
            {
                bool expectedDone = (i % 3) <= round;
                Assert.Equal(expectedDone, tasks[i].IsCompleted);
            }
        }

        for (int i = 0; i < count; i++)
            Assert.Empty(await tasks[i]);
        Assert.Empty(Entries(owner));

        // A new operation reusing a freed slot must ignore all 300 stale replies.
        object next = CreateRequestEntry(owner);
        RegisterEntry(owner, next);
        IntPtr nextContext = (IntPtr)Property(next, "Context");
        Invoke(next, "PublishRequest", 999UL);
        var nextTask = (Task<IReadOnlyList<Message>>)Property(next, "Task");
        for (int i = 0; i < count; i++)
            DeliverReply(owner, contexts[i], (ulong)(i + 1));
        Assert.False(nextTask.IsCompleted);
        DeliverReply(owner, nextContext, 999UL);
        Assert.Empty(await nextTask);
        Assert.Empty(Entries(owner));
    }

    [Fact]
    public async Task Cancelled_request_ignores_late_reply_and_reused_slot_stays_isolated()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);
        Func<IntPtr, object?> find = BindFind(owner);

        using var cts = new CancellationTokenSource();
        object first = CreateRequestEntry(owner, cts.Token);
        RegisterEntry(owner, first);
        IntPtr firstContext = (IntPtr)Property(first, "Context");
        Invoke(first, "PublishRequest", 41UL);
        var firstTask = (Task<IReadOnlyList<Message>>)Property(first, "Task");

        cts.Cancel();
        Assert.True(firstTask.IsCanceled);
        // Detached entry stays registered until its late completion arrives.
        Assert.Same(first, find(firstContext));

        // Late reply retires the detached entry without altering the canceled result.
        DeliverReply(owner, firstContext, 41UL);
        Assert.True(firstTask.IsCanceled);
        Assert.Null(find(firstContext));
        Assert.Empty(Entries(owner));

        // Next operation reuses the freed slot and ignores any extra duplicate for the canceled one.
        object second = CreateRequestEntry(owner);
        RegisterEntry(owner, second);
        IntPtr secondContext = (IntPtr)Property(second, "Context");
        Assert.NotEqual(firstContext, secondContext);
        Invoke(second, "PublishRequest", 42UL);
        var secondTask = (Task<IReadOnlyList<Message>>)Property(second, "Task");
        DeliverReply(owner, firstContext, 41UL);
        Assert.False(secondTask.IsCompleted);
        DeliverReply(owner, secondContext, 42UL);
        Assert.Empty(await secondTask);
        Assert.Empty(Entries(owner));
    }

    [Fact]
    public async Task Close_terminates_all_outstanding_once_and_ignores_late_replies()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);
        Func<IntPtr, object?> find = BindFind(owner);

        const int count = 100;
        var contexts = new IntPtr[count];
        var tasks = new Task<IReadOnlyList<Message>>[count];
        for (int i = 0; i < count; i++)
        {
            object entry = CreateRequestEntry(owner);
            RegisterEntry(owner, entry);
            Invoke(entry, "PublishRequest", (ulong)(i + 1));
            contexts[i] = (IntPtr)Property(entry, "Context");
            tasks[i] = (Task<IReadOnlyList<Message>>)Property(entry, "Task");
        }

        dealer.Close();

        for (int i = 0; i < count; i++)
        {
            Assert.True(tasks[i].IsFaulted);
            ZlinkRequestException error = await Assert.ThrowsAsync<ZlinkRequestException>(() => tasks[i]);
            Assert.Equal(ZlinkRequestException.ErrorCode.Terminated, error.Result);
            Assert.Null(find(contexts[i]));
            DeliverReply(owner, contexts[i], (ulong)(i + 1));
        }

        Assert.Empty(Entries(owner));
        object extra = CreateRequestEntry(owner);
        Assert.Throws<ZlinkSubmitException>(() => RegisterEntry(owner, extra));
    }

    [Fact]
    public void Concurrent_registration_lookup_and_removal_never_shares_slot()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);
        Func<IntPtr, object?> find = BindFind(owner);

        int mismatches = 0;
        var threads = new Thread[4];
        for (int t = 0; t < threads.Length; t++)
        {
            threads[t] = new Thread(() =>
            {
                var held = new List<(IntPtr Context, object Entry)>(8);
                for (int i = 0; i < 20000; i++)
                {
                    object entry = CreateRequestEntry(owner);
                    RegisterEntry(owner, entry);
                    IntPtr ctx = (IntPtr)Property(entry, "Context");
                    if (ctx == IntPtr.Zero)
                        Interlocked.Increment(ref mismatches);
                    held.Add((ctx, entry));
                    if (held.Count > (i % 7))
                    {
                        foreach (var (c, mine) in held)
                        {
                            if (!ReferenceEquals(find(c), mine))
                                Interlocked.Increment(ref mismatches);
                            Invoke(owner, "Remove", mine);
                            if (find(c) is not null)
                                Interlocked.Increment(ref mismatches);
                        }
                        held.Clear();
                    }
                }
                foreach (var (c, mine) in held)
                {
                    if (!ReferenceEquals(find(c), mine))
                        Interlocked.Increment(ref mismatches);
                    Invoke(owner, "Remove", mine);
                    if (find(c) is not null)
                        Interlocked.Increment(ref mismatches);
                }
            });
        }

        foreach (Thread thread in threads)
            thread.Start();
        foreach (Thread thread in threads)
            thread.Join();

        Assert.Equal(0, mismatches);
        Assert.Empty(Entries(owner));
    }

    [Fact]
    public async Task Native_drain_closes_late_and_duplicate_completions_exactly_once()
    {
        if (!OperatingSystem.IsLinux())
            return;
        if (Environment.GetEnvironmentVariable(ScenarioVariable) is not { } selected)
        {
            await InvalidWaitTokenErrnoTests.RunScenario("lookup-drain",
                GetType(), nameof(Native_drain_closes_late_and_duplicate_completions_exactly_once),
                ScenarioVariable, ShimSource);
            return;
        }
        if (selected != "lookup-drain")
            return;

        IntPtr shim = NativeLibrary.Load(Environment.GetEnvironmentVariable("ZLINK_LIBRARY_PATH")!);
        try
        {
            T Export<T>(string name) where T : Delegate =>
                Marshal.GetDelegateForFunctionPointer<T>(NativeLibrary.GetExport(shim, name));

            var enqueue = Export<EnqueueReply>("fixture_enqueue_reply");
            var lastContext = Export<GetLastContext>("fixture_last_context");
            var lastToken = Export<GetLastToken>("fixture_last_token");
            var closeCount = Export<GetCloseCount>("fixture_close_count");

            using var context = Zlink.CreateContext();
            using var dealer = context.CreateDealerSocket();
            using var poller = Zlink.CreatePoller();
            poller.Add(dealer, PollEventFlags.PollCompletion, 1);
            object owner = Owner(dealer);

            using var payload = Message.From("req1");
            var first = dealer.Request().Message(payload).Timeout(Deadline).Async();
            IntPtr firstCtx = lastContext();
            ulong firstTok = lastToken();

            enqueue(firstCtx, firstTok);
            Assert.Equal(1, (int)Property(CompletionRegistrationAccess.Drain(owner, poller), "TotalCount"));
            Assert.Empty(await first.Reply.WaitAsync(Deadline));
            Assert.Equal(1, closeCount());

            using var payload2 = Message.From("req2");
            var second = dealer.Request().Message(payload2).Timeout(Deadline).Async();
            IntPtr secondCtx = lastContext();
            ulong secondTok = lastToken();
            Assert.NotEqual(firstCtx, secondCtx);

            // Two stale/duplicate replies for req1 followed by req2's own reply.
            enqueue(firstCtx, firstTok);
            enqueue(firstCtx, firstTok);
            enqueue(secondCtx, secondTok);
            Assert.Equal(3, (int)Property(CompletionRegistrationAccess.Drain(owner, poller), "TotalCount"));
            Assert.Empty(await second.Reply.WaitAsync(Deadline));
            Assert.Equal(4, closeCount());

            // Close terminates pending req3 and subsequent drain consumes 0 records.
            using var payload3 = Message.From("req3");
            var third = dealer.Request().Message(payload3).Timeout(Deadline).Async();
            IntPtr thirdCtx = lastContext();
            ulong thirdTok = lastToken();
            dealer.Close();
            ZlinkRequestException error = await Assert.ThrowsAsync<ZlinkRequestException>(
                () => third.Reply.WaitAsync(Deadline));
            Assert.Equal(ZlinkRequestException.ErrorCode.Terminated, error.Result);

            enqueue(thirdCtx, thirdTok);
            Assert.Equal(0, (int)Property(CompletionRegistrationAccess.Drain(owner, poller), "TotalCount"));
            Assert.Equal(4, closeCount());
            Assert.Empty(Entries(owner));
        }
        finally
        {
            NativeLibrary.Free(shim);
        }
    }
}
