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

    private static readonly BindingFlags AllStatic =
        BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic;

    private static Func<IntPtr, object?> BindFind(object owner)
    {
        MethodInfo method = owner.GetType().GetMethod("Find", AllInstance)!;
        return method.CreateDelegate<Func<IntPtr, object?>>(owner);
    }

    private static object CreateBoundedOwner(ISocket socket, int maxSegments)
    {
        object existing = Owner(socket);
        object handle = Field(existing, "_handle");
        object socketType = Field(existing, "_socketType");
        return Create(existing.GetType(), handle, socketType, maxSegments);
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

    private static bool DecodeKey(Type ownerType, IntPtr key, int slotLimit, out int index)
    {
        MethodInfo method = ownerType.GetMethod("DecodeKey", AllStatic)!;
        object?[] args = [key, slotLimit, 0];
        bool ok = (bool)method.Invoke(null, args)!;
        index = (int)args[2]!;
        return ok;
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
        Type ownerType = owner.GetType();
        int limit = (int)Field(owner, "_slotLimit");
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
        Assert.True(DecodeKey(ownerType, firstContext, limit, out int firstIdx));
        Assert.True(DecodeKey(ownerType, secondContext, limit, out int secondIdx));
        Assert.Equal(firstIdx, secondIdx);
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

        // Stale reply must never stall Capture/Join on an unpublished slot occupying index 0.
        object unpublished = CreateRequestEntry(owner);
        RegisterEntry(owner, unpublished);
        IntPtr unpubContext = (IntPtr)Property(unpublished, "Context");
        Assert.True(DecodeKey(ownerType, unpubContext, limit, out int unpubIdx));
        Assert.Equal(0, unpubIdx);
        Assert.NotEqual(firstContext, unpubContext);
        Assert.Null(find(firstContext));
        using var drainDone = new ManualResetEventSlim(false);
        var drainer = new Thread(() =>
        {
            DeliverReply(owner, firstContext, 11UL);
            drainDone.Set();
        });
        drainer.Start();
        bool finishedWithoutPublish = drainDone.Wait(TimeSpan.FromSeconds(2));
        Invoke(unpublished, "AbortBeforeNativeWait",
            new ZlinkSubmitException(SubmitResult.Terminated, Errno("EShutdown")));
        drainer.Join(TimeSpan.FromSeconds(2));
        Assert.True(finishedWithoutPublish);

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
    public void Free_stack_aba_across_32bit_tag_wrap()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();

        foreach (bool cross32BitWrap in new[] { false, true })
        {
            object owner = CreateBoundedOwner(dealer, 1);
            Type ownerType = owner.GetType();
            int limit = (int)Field(owner, "_slotLimit");
            Func<IntPtr, object?> find = BindFind(owner);

            object e0 = CreateRequestEntry(owner);
            object e1 = CreateRequestEntry(owner);
            object e2 = CreateRequestEntry(owner);
            RegisterEntry(owner, e0);
            RegisterEntry(owner, e1);
            RegisterEntry(owner, e2);

            // Push C(2), then B(1), then A(0) so free stack is A -> B -> C.
            Invoke(owner, "Remove", e2);
            Invoke(owner, "Remove", e1);
            Invoke(owner, "Remove", e0);

            int armed = 1;
            using var paused = new ManualResetEventSlim(false);
            using var release = new ManualResetEventSlim(false);
            SetField(owner, "_beforePopFreeCas", (Action)(() =>
            {
                if (Interlocked.Exchange(ref armed, 0) == 1)
                {
                    paused.Set();
                    Assert.True(release.Wait(Deadline));
                }
            }));

            object t1Entry = CreateRequestEntry(owner);
            Exception? t1Error = null;
            var t1 = new Thread(() =>
            {
                try { RegisterEntry(owner, t1Entry); }
                catch (Exception ex) { t1Error = ex; }
            });
            t1.Start();
            Assert.True(paused.Wait(Deadline));

            // T2 pops A, B, C (keeping B and C live), then returns A to the free stack.
            object a = CreateRequestEntry(owner);
            object b = CreateRequestEntry(owner);
            object c = CreateRequestEntry(owner);
            RegisterEntry(owner, a);
            RegisterEntry(owner, b);
            RegisterEntry(owner, c);
            IntPtr aCtx = (IntPtr)Property(a, "Context");
            IntPtr bCtx = (IntPtr)Property(b, "Context");
            IntPtr cCtx = (IntPtr)Property(c, "Context");
            Assert.True(DecodeKey(ownerType, aCtx, limit, out int aIdx) && aIdx == 0);
            Assert.True(DecodeKey(ownerType, bCtx, limit, out int bIdx) && bIdx == 1);
            Assert.True(DecodeKey(ownerType, cCtx, limit, out int cIdx) && cIdx == 2);

            // 4th modification since T1's load (pop A, pop B, pop C, push A).
            Invoke(owner, "Remove", a);
            if (cross32BitWrap)
                Invoke(owner, "AdvanceFreeTagForTest", (1UL << 32) - 4UL);

            release.Set();
            Assert.True(t1.Join(Deadline));
            SetField(owner, "_beforePopFreeCas", null!);
            Assert.Null(t1Error);

            IntPtr t1Ctx = (IntPtr)Property(t1Entry, "Context");
            Assert.True(DecodeKey(ownerType, t1Ctx, limit, out int t1Idx) && t1Idx == 0);

            // Free stack must now be empty, NOT pointing at live slot B(1).
            object d = CreateRequestEntry(owner);
            RegisterEntry(owner, d);
            IntPtr dCtx = (IntPtr)Property(d, "Context");
            Assert.True(DecodeKey(ownerType, dCtx, limit, out int dIdx) && dIdx == 3);
            Assert.Same(t1Entry, find(t1Ctx));
            Assert.Same(b, find(bCtx));
            Assert.Same(c, find(cCtx));
            Assert.Same(d, find(dCtx));

            Invoke(owner, "Remove", t1Entry);
            Invoke(owner, "Remove", b);
            Invoke(owner, "Remove", c);
            Invoke(owner, "Remove", d);
            Assert.Empty(Entries(owner));
        }
    }

    [Fact]
    public void Key_geometry_and_wide_generation_across_all_segments()
    {
        Assert.Equal(8, IntPtr.Size);
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);
        Type ownerType = owner.GetType();
        Func<IntPtr, object?> find = BindFind(owner);

        int indexBits = (int)ownerType.GetField("IndexBits", AllStatic)!.GetValue(null)!;
        int generationBits = (int)ownerType.GetField("GenerationBits", AllStatic)!.GetValue(null)!;
        int tagBits = (int)ownerType.GetField("TagBits", AllStatic)!.GetValue(null)!;
        int maxSegments = (int)ownerType.GetField("MaxSegmentCount", AllStatic)!.GetValue(null)!;
        int firstSegment = (int)ownerType.GetField("FirstSegment", AllStatic)!.GetValue(null)!;
        ulong indexMask = (ulong)ownerType.GetField("IndexMask", AllStatic)!.GetValue(null)!;
        ulong generationMask = (ulong)ownerType.GetField("GenerationMask", AllStatic)!.GetValue(null)!;

        Assert.Equal(24, indexBits);
        Assert.Equal(40, generationBits);
        Assert.Equal(40, tagBits);
        Assert.Equal(18, maxSegments);
        int maxLimit = (int)InvokeStatic(ownerType, "SlotLimitFor", maxSegments)!;
        Assert.Equal((64 << 18) - 64, maxLimit);
        Assert.True((ulong)maxLimit <= indexMask);

        Assert.Equal(0, (int)InvokeStatic(ownerType, "SegmentOfIndex", 0)!);
        Assert.Equal(0, (int)InvokeStatic(ownerType, "SegmentOfIndex", 63)!);
        Assert.Equal(1, (int)InvokeStatic(ownerType, "SegmentOfIndex", 64)!);
        Assert.Equal(1, (int)InvokeStatic(ownerType, "SegmentOfIndex", 191)!);
        Assert.Equal(2, (int)InvokeStatic(ownerType, "SegmentOfIndex", 192)!);
        Assert.Equal(17, (int)InvokeStatic(ownerType, "SegmentOfIndex", maxLimit - 1)!);

        for (int s = 0; s < maxSegments; s++)
        {
            int start = (firstSegment << s) - firstSegment;
            int end = start + (firstSegment << s) - 1;
            foreach (int idx in new[] { start, end })
            {
                Assert.Equal(s, (int)InvokeStatic(ownerType, "SegmentOfIndex", idx)!);
                foreach (ulong gen in new[] { 1UL, 1UL << 39, generationMask })
                {
                    IntPtr key = (IntPtr)InvokeStatic(ownerType, "EncodeKey", gen, idx)!;
                    Assert.NotEqual(IntPtr.Zero, key);
                    Assert.True(DecodeKey(ownerType, key, maxLimit, out int decoded));
                    Assert.Equal(idx, decoded);
                }
            }
        }
        Assert.Equal(1UL, (ulong)InvokeStatic(ownerType, "NextGeneration", generationMask)!);
        Assert.False(DecodeKey(ownerType, IntPtr.Zero, maxLimit, out _));
        Assert.False(DecodeKey(ownerType, (IntPtr)InvokeStatic(ownerType, "EncodeKey", 0UL, 1)!, maxLimit, out _));
        Assert.False(DecodeKey(ownerType, (IntPtr)InvokeStatic(ownerType, "EncodeKey", 1UL, maxLimit)!, maxLimit, out _));

        // Reuse slot 0 100,000 times (far beyond 32-bit 4,095 and 8,191 wrap periods).
        object first = CreateRequestEntry(owner);
        RegisterEntry(owner, first);
        IntPtr firstCtx = (IntPtr)Property(first, "Context");
        Assert.True(DecodeKey(ownerType, firstCtx, maxLimit, out int firstIdx) && firstIdx == 0);
        Invoke(owner, "Remove", first);

        for (int reuse = 1; reuse <= 100_000; reuse++)
        {
            object entry = CreateRequestEntry(owner);
            RegisterEntry(owner, entry);
            IntPtr ctx = (IntPtr)Property(entry, "Context");
            Assert.NotEqual(IntPtr.Zero, ctx);
            Assert.NotEqual(firstCtx, ctx);
            Assert.True(DecodeKey(ownerType, ctx, maxLimit, out int idx) && idx == 0);
            Invoke(owner, "Remove", entry);
        }

        object unpublished = CreateRequestEntry(owner);
        RegisterEntry(owner, unpublished);
        IntPtr unpubCtx = (IntPtr)Property(unpublished, "Context");
        Assert.True(DecodeKey(ownerType, unpubCtx, maxLimit, out int unpubIdx) && unpubIdx == 0);
        Assert.NotEqual(firstCtx, unpubCtx);
        Assert.Null(find(firstCtx));
        Invoke(owner, "Remove", unpublished);
        Assert.Empty(Entries(owner));
    }

    [Fact]
    public void Segment_allocation_failure_leaks_no_slots()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();

        // Segment 0 failure on index 0 must not lose index 0.
        object owner1 = CreateBoundedOwner(dealer, 1);
        Type ownerType = owner1.GetType();
        int failSeg0 = 1;
        SetField(owner1, "_beforeSegmentAllocate", (Action<int>)(seg =>
        {
            if (seg == 0 && Interlocked.Exchange(ref failSeg0, 0) == 1)
                throw new OutOfMemoryException("injected segment 0 failure");
        }));
        Assert.Throws<OutOfMemoryException>(() => RegisterEntry(owner1, CreateRequestEntry(owner1)));
        Assert.Equal(0, (int)Field(owner1, "_allocated"));
        SetField(owner1, "_beforeSegmentAllocate", null!);

        var entries1 = new List<object>(64);
        for (int i = 0; i < 64; i++)
        {
            object entry = CreateRequestEntry(owner1);
            RegisterEntry(owner1, entry);
            Assert.True(DecodeKey(ownerType, (IntPtr)Property(entry, "Context"), 64, out int idx));
            Assert.Equal(i, idx);
            entries1.Add(entry);
        }
        ZlinkSubmitException overflow1 = Assert.Throws<ZlinkSubmitException>(
            () => RegisterEntry(owner1, CreateRequestEntry(owner1)));
        Assert.Equal(ZlinkSubmitException.ErrorCode.OutOfMemory, overflow1.Result);
        Assert.Equal(Errno("ENoMem"), overflow1.NativeErrno);
        foreach (object entry in entries1)
            Invoke(owner1, "Remove", entry);

        // Segment 1 failure on index 64 must not lose index 64.
        object owner2 = CreateBoundedOwner(dealer, 2);
        var entries2 = new List<object>(192);
        for (int i = 0; i < 64; i++)
        {
            object entry = CreateRequestEntry(owner2);
            RegisterEntry(owner2, entry);
            entries2.Add(entry);
        }
        int failSeg1 = 1;
        SetField(owner2, "_beforeSegmentAllocate", (Action<int>)(seg =>
        {
            if (seg == 1 && Interlocked.Exchange(ref failSeg1, 0) == 1)
                throw new OutOfMemoryException("injected segment 1 failure");
        }));
        Assert.Throws<OutOfMemoryException>(() => RegisterEntry(owner2, CreateRequestEntry(owner2)));
        Assert.Equal(64, (int)Field(owner2, "_allocated"));
        SetField(owner2, "_beforeSegmentAllocate", null!);

        for (int i = 64; i < 192; i++)
        {
            object entry = CreateRequestEntry(owner2);
            RegisterEntry(owner2, entry);
            Assert.True(DecodeKey(ownerType, (IntPtr)Property(entry, "Context"), 192, out int idx));
            Assert.Equal(i, idx);
            entries2.Add(entry);
        }
        ZlinkSubmitException overflow2 = Assert.Throws<ZlinkSubmitException>(
            () => RegisterEntry(owner2, CreateRequestEntry(owner2)));
        Assert.Equal(ZlinkSubmitException.ErrorCode.OutOfMemory, overflow2.Result);
        Assert.Equal(Errno("ENoMem"), overflow2.NativeErrno);
        foreach (object entry in entries2)
            Invoke(owner2, "Remove", entry);
        Assert.Empty(Entries(owner2));
    }

    [Fact]
    public void Capacity_boundary_no_spurious_enomem()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();

        // Part A: Deterministic interleaving (sol-review1:422).
        {
            object owner = CreateBoundedOwner(dealer, 1);
            Func<IntPtr, object?> find = BindFind(owner);
            var held = new List<object>(63);
            for (int i = 0; i < 63; i++)
            {
                object entry = CreateRequestEntry(owner);
                RegisterEntry(owner, entry);
                held.Add(entry);
            }

            using var arrived = new CountdownEvent(2);
            using var releaseT2 = new ManualResetEventSlim(false);
            using var releaseT1 = new ManualResetEventSlim(false);
            using var role = new ThreadLocal<int>(() => 0);
            SetField(owner, "_afterPopFreeEmpty", (Action)(() =>
            {
                int myRole = role.Value;
                if (myRole == 0)
                    return;
                role.Value = 0;
                arrived.Signal();
                if (myRole == 2)
                    Assert.True(releaseT2.Wait(Deadline));
                else if (myRole == 1)
                    Assert.True(releaseT1.Wait(Deadline));
            }));

            object t1Entry = CreateRequestEntry(owner);
            object t2Entry = CreateRequestEntry(owner);
            Exception? t1Error = null;
            Exception? t2Error = null;
            using var t2Done = new ManualResetEventSlim(false);

            var t1 = new Thread(() =>
            {
                role.Value = 1;
                try { RegisterEntry(owner, t1Entry); }
                catch (Exception ex) { t1Error = ex; }
            });
            var t2 = new Thread(() =>
            {
                role.Value = 2;
                try { RegisterEntry(owner, t2Entry); }
                catch (Exception ex) { t2Error = ex; }
                finally { t2Done.Set(); }
            });
            t1.Start();
            t2.Start();

            Assert.True(arrived.Wait(Deadline));
            // T3 releases slot 0 to _free while T1 and T2 are paused after seeing empty _free.
            Invoke(owner, "Remove", held[0]);
            // T2 claims the last unallocated index 63 -> _allocated == 64.
            releaseT2.Set();
            Assert.True(t2Done.Wait(Deadline));
            // T1 resumes: must re-check _free and claim slot 0 instead of throwing ENOMEM.
            releaseT1.Set();
            Assert.True(t1.Join(Deadline));
            Assert.True(t2.Join(Deadline));
            SetField(owner, "_afterPopFreeEmpty", null!);

            Assert.Null(t1Error);
            Assert.Null(t2Error);
            Assert.Same(t1Entry, find((IntPtr)Property(t1Entry, "Context")));
            Assert.Same(t2Entry, find((IntPtr)Property(t2Entry, "Context")));

            // All 64 slots genuinely occupied -> 65th must fail with OutOfMemory/ENoMem.
            ZlinkSubmitException overflow = Assert.Throws<ZlinkSubmitException>(
                () => RegisterEntry(owner, CreateRequestEntry(owner)));
            Assert.Equal(ZlinkSubmitException.ErrorCode.OutOfMemory, overflow.Result);
            Assert.Equal(Errno("ENoMem"), overflow.NativeErrno);

            Invoke(owner, "Remove", t1Entry);
            Invoke(owner, "Remove", t2Entry);
            for (int i = 1; i < 63; i++)
                Invoke(owner, "Remove", held[i]);
            Assert.Empty(Entries(owner));
        }

        // Part B: Tight boundary handoff at 64/64 and 192/192 (2,000 cycles).
        foreach (int segments in new[] { 1, 2 })
        {
            object owner = CreateBoundedOwner(dealer, segments);
            int limit = (int)Field(owner, "_slotLimit");
            Func<IntPtr, object?> find = BindFind(owner);
            var occupied = new List<object>(limit - 1);
            for (int i = 0; i < limit - 1; i++)
            {
                object entry = CreateRequestEntry(owner);
                RegisterEntry(owner, entry);
                occupied.Add(entry);
            }

            object initialLast = CreateRequestEntry(owner);
            RegisterEntry(owner, initialLast);
            object? toRelease = initialLast;
            int freed = 0;
            int spuriousEnomem = 0;
            int mismatches = 0;
            const int handoffs = 2000;

            var releaser = new Thread(() =>
            {
                for (int i = 0; i < handoffs; i++)
                {
                    object? entry;
                    while ((entry = Interlocked.Exchange(ref toRelease, null)) is null)
                        Thread.Yield();
                    Invoke(owner, "Remove", entry);
                    Volatile.Write(ref freed, 1);
                }
            });
            var reserver = new Thread(() =>
            {
                for (int i = 0; i < handoffs; i++)
                {
                    while (Interlocked.Exchange(ref freed, 0) == 0)
                        Thread.Yield();
                    object mine = CreateRequestEntry(owner);
                    try
                    {
                        RegisterEntry(owner, mine);
                        if (!ReferenceEquals(find((IntPtr)Property(mine, "Context")), mine))
                            Interlocked.Increment(ref mismatches);
                        Volatile.Write(ref toRelease, mine);
                    }
                    catch (ZlinkSubmitException ex)
                    {
                        if (ex.Result == ZlinkSubmitException.ErrorCode.OutOfMemory)
                            Interlocked.Increment(ref spuriousEnomem);
                        else
                            Interlocked.Increment(ref mismatches);
                        Volatile.Write(ref toRelease, occupied[0]);
                    }
                }
            });
            releaser.Start();
            reserver.Start();
            Assert.True(releaser.Join(TimeSpan.FromSeconds(10)));
            Assert.True(reserver.Join(TimeSpan.FromSeconds(10)));
            Assert.Equal(0, spuriousEnomem);
            Assert.Equal(0, mismatches);

            object? finalEntry = Volatile.Read(ref toRelease);
            Assert.NotNull(finalEntry);
            Invoke(owner, "Remove", finalEntry!);
            foreach (object entry in occupied)
                Invoke(owner, "Remove", entry);
            Assert.Empty(Entries(owner));
        }
    }

    [Fact]
    public void Moving_free_slot_no_spurious_segment_growth()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);
        Type ownerType = owner.GetType();
        int limit = (int)Field(owner, "_slotLimit");
        int seg01Limit = (int)InvokeStatic(ownerType, "SlotLimitFor", 2)!;
        Func<IntPtr, object?> find = BindFind(owner);

        var entries = new object?[seg01Limit];
        for (int i = 0; i < seg01Limit; i++)
        {
            object entry = CreateRequestEntry(owner);
            RegisterEntry(owner, entry);
            entries[i] = entry;
        }
        Invoke(owner, "Remove", entries[64]!);
        Invoke(owner, "Remove", entries[128]!);
        entries[64] = null;
        entries[128] = null;

        int segOverflows = 0;
        SetField(owner, "_beforeSegmentAllocate", (Action<int>)(seg =>
        {
            if (seg >= 2)
            {
                Interlocked.Increment(ref segOverflows);
                throw new OutOfMemoryException($"unexpected segment {seg} allocation");
            }
        }));

        int stop = 0;
        int mismatches = 0;
        var shuttle = new Thread(() =>
        {
            while (Volatile.Read(ref stop) == 0)
            {
                object mine = CreateRequestEntry(owner);
                try
                {
                    RegisterEntry(owner, mine);
                    if (!ReferenceEquals(find((IntPtr)Property(mine, "Context")), mine))
                        Interlocked.Increment(ref mismatches);
                    Invoke(owner, "Remove", mine);
                }
                catch
                {
                    Interlocked.Increment(ref mismatches);
                }
            }
        });
        shuttle.Start();

        for (int iter = 0; iter < 20_000; iter++)
        {
            object mine = CreateRequestEntry(owner);
            RegisterEntry(owner, mine);
            IntPtr ctx = (IntPtr)Property(mine, "Context");
            if (!DecodeKey(ownerType, ctx, limit, out int idx) || idx >= seg01Limit ||
                !ReferenceEquals(find(ctx), mine))
                Interlocked.Increment(ref mismatches);
            Invoke(owner, "Remove", mine);
        }

        Volatile.Write(ref stop, 1);
        Assert.True(shuttle.Join(TimeSpan.FromSeconds(10)));
        SetField(owner, "_beforeSegmentAllocate", null!);

        Assert.Equal(0, segOverflows);
        Assert.Equal(0, mismatches);
        Assert.Equal(seg01Limit, (int)Field(owner, "_allocated"));
        foreach (object? entry in entries)
        {
            if (entry is not null)
                Invoke(owner, "Remove", entry);
        }
        Assert.Empty(Entries(owner));
    }

    [Fact]
    public void Multiple_joiners_all_wake_on_publish_and_abort()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);
        const int joinerCount = 4;

        // Case 1: PublishRequest wakes all concurrent joiners.
        {
            object entry = CreateRequestEntry(owner);
            RegisterEntry(owner, entry);
            using var start = new Barrier(joinerCount);
            using var entered = new CountdownEvent(joinerCount);
            using var done = new CountdownEvent(joinerCount);
            var results = new long[joinerCount];
            var errors = new Exception?[joinerCount];
            var threads = new Thread[joinerCount];
            for (int i = 0; i < joinerCount; i++)
            {
                int slot = i;
                threads[slot] = new Thread(() =>
                {
                    try
                    {
                        start.SignalAndWait(Deadline);
                        entered.Signal();
                        results[slot] = (long)entry.GetType().BaseType!
                            .GetMethod("Join", AllInstance)!.Invoke(entry, null)!;
                    }
                    catch (Exception ex) { errors[slot] = ex; }
                    finally { done.Signal(); }
                });
                threads[slot].Start();
            }
            Assert.True(entered.Wait(Deadline));
            WaitForJoinerStack(entry, joinerCount);

            Invoke(entry, "PublishRequest", 42UL);
            Assert.True(done.Wait(Deadline), "all joiners must wake on PublishRequest");
            for (int i = 0; i < joinerCount; i++)
            {
                Assert.True(threads[i].Join(Deadline));
                Assert.Null(errors[i]);
                Assert.Equal(4L, results[i] & 15L); // Phase.Reply == 4
            }
            Invoke(owner, "Remove", entry);
        }

        // Case 2: AbortBeforeNativeWait wakes all concurrent joiners.
        {
            object entry = CreateRequestEntry(owner);
            RegisterEntry(owner, entry);
            using var start = new Barrier(joinerCount);
            using var entered = new CountdownEvent(joinerCount);
            using var done = new CountdownEvent(joinerCount);
            var results = new long[joinerCount];
            var errors = new Exception?[joinerCount];
            var threads = new Thread[joinerCount];
            for (int i = 0; i < joinerCount; i++)
            {
                int slot = i;
                threads[slot] = new Thread(() =>
                {
                    try
                    {
                        start.SignalAndWait(Deadline);
                        entered.Signal();
                        results[slot] = (long)entry.GetType().BaseType!
                            .GetMethod("Join", AllInstance)!.Invoke(entry, null)!;
                    }
                    catch (Exception ex) { errors[slot] = ex; }
                    finally { done.Signal(); }
                });
                threads[slot].Start();
            }
            Assert.True(entered.Wait(Deadline));
            WaitForJoinerStack(entry, joinerCount);

            Invoke(entry, "AbortBeforeNativeWait",
                new ZlinkSubmitException(SubmitResult.Terminated, Errno("EShutdown")));
            Assert.True(done.Wait(Deadline), "all joiners must wake on AbortBeforeNativeWait");
            for (int i = 0; i < joinerCount; i++)
            {
                Assert.True(threads[i].Join(Deadline));
                Assert.Null(errors[i]);
                Assert.Equal(7L, results[i] & 15L); // Phase.Terminal == 7
            }
        }
        Assert.Empty(Entries(owner));
    }

    private static void WaitForJoinerStack(object entry, int expected)
    {
        FieldInfo joinersField = entry.GetType().BaseType!.GetField("_joiners", AllInstance)!;
        long deadline = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 5;
        while (Stopwatch.GetTimestamp() < deadline)
        {
            int count = 0;
            object? node = joinersField.GetValue(entry);
            while (node is not null)
            {
                count++;
                node = node.GetType().GetField("Next", AllInstance)!.GetValue(node);
            }
            if (count == expected)
                return;
            Thread.Sleep(1);
        }
        Assert.Fail($"expected {expected} joiners queued on _joiners");
    }

    [Fact]
    public void Concurrent_registration_lookup_and_removal_never_shares_slot()
    {
        Assert.True(CoreTestSupport.IsNativeAvailable());
        using var context = Zlink.CreateContext();
        using var dealer = context.CreateDealerSocket();
        object owner = Owner(dealer);
        Func<IntPtr, object?> find = BindFind(owner);

        // Four threads each hold up to 128 live entries across synchronized
        // bursts so concurrent registrations cross beyond segment 0 (64) and
        // segment 1 (192), exercising multi-segment allocation and publication.
        int mismatches = 0;
        const int threadCount = 4;
        using var barrier = new Barrier(threadCount);
        var threads = new Thread[threadCount];
        for (int t = 0; t < threadCount; t++)
        {
            threads[t] = new Thread(() =>
            {
                var held = new List<(IntPtr Context, object Entry)>(128);
                // Phase 1: synchronized burst crossing segments 0 -> 1 -> 2.
                barrier.SignalAndWait();
                for (int i = 0; i < 128; i++)
                {
                    object entry = CreateRequestEntry(owner);
                    RegisterEntry(owner, entry);
                    IntPtr ctx = (IntPtr)Property(entry, "Context");
                    if (ctx == IntPtr.Zero || !ReferenceEquals(find(ctx), entry))
                        Interlocked.Increment(ref mismatches);
                    held.Add((ctx, entry));
                }
                barrier.SignalAndWait();
                foreach (var (c, mine) in held)
                {
                    if (!ReferenceEquals(find(c), mine))
                        Interlocked.Increment(ref mismatches);
                    Invoke(owner, "Remove", mine);
                    if (find(c) is not null)
                        Interlocked.Increment(ref mismatches);
                }
                held.Clear();

                // Phase 2: high-churn concurrent reuse and multi-segment occupancy.
                for (int round = 0; round < 200; round++)
                {
                    int batch = 64 + (round % 65);
                    for (int i = 0; i < batch; i++)
                    {
                        object entry = CreateRequestEntry(owner);
                        RegisterEntry(owner, entry);
                        IntPtr ctx = (IntPtr)Property(entry, "Context");
                        if (ctx == IntPtr.Zero)
                            Interlocked.Increment(ref mismatches);
                        held.Add((ctx, entry));
                    }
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
            });
        }

        foreach (Thread thread in threads)
            thread.Start();
        foreach (Thread thread in threads)
            thread.Join();

        Assert.Equal(0, mismatches);
        Assert.Empty(Entries(owner));
        int allocated = (int)Field(owner, "_allocated");
        Assert.True(allocated >= 192, $"Expected multi-segment allocation (>=192), got {allocated}");
        Array segments = (Array)Field(owner, "_segments");
        Assert.NotNull(segments.GetValue(1));
        Assert.NotNull(segments.GetValue(2));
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
