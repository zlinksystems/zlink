// SPDX-License-Identifier: MPL-2.0

using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Systems.Zlink.Runtime.Native;
using Systems.Zlink.Runtime.Sockets.Internal;

namespace Systems.Zlink;

/// <summary>
///     Owns one socket's native completion drain and operation registry. Raw
///     completion records never escape this type.
/// </summary>
internal sealed class CompletionOwner
{
    private const int DontWait = 1;
    private readonly SocketHandle _handle;
    private readonly SocketType _socketType;
    private List<CompletionEntry>? _retries;

    private static readonly bool s_platformValidated = ValidatePlatform();

    private static bool ValidatePlatform()
    {
        if (IntPtr.Size != 8)
            throw new PlatformNotSupportedException(
                "zlink .NET binding requires a 64-bit platform (doc/building/platforms.ko.md)");
        if ((ulong)SlotLimitFor(MaxSegmentCount) > IndexMask)
            throw new InvalidOperationException(
                "all slot indices + 1 must fit in IndexBits with 0 reserved for empty");
        return true;
    }

    internal CompletionOwner(SocketHandle handle, SocketType socketType,
        int maxSegments = MaxSegmentCount)
    {
        _ = s_platformValidated;
        _handle = handle;
        _socketType = socketType;
        _segmentCount = maxSegments <= 0
            ? 1
            : (maxSegments < MaxSegmentCount ? maxSegments : MaxSegmentCount);
        _slotLimit = SlotLimitFor(_segmentCount);
    }

    internal SendSubmission SendAsync(RoutingId? target,
        IReadOnlyList<Message> parts, CancellationToken cancellationToken)
    {
        ValidateSend(parts);
        cancellationToken.ThrowIfCancellationRequested();
        _handle.EnsureSubmitOpen();

        // The entry is registered before the submit so that a WRITABLE record
        // pulled by the drain before this call returns finds it. Capture joins
        // the pre-return completion inside the entry, as request does.
        var hasPublicOwner = HasPublicOwner();
        SendCompletionEntry? entry = null;
        if (hasPublicOwner || cancellationToken.CanBeCanceled)
        {
            entry = new SendCompletionEntry(this, target, cancellationToken);
            Register(entry);
        }
        try
        {
            var attempt = SubmitSend(target, parts, DontWait,
                entry?.Context ?? IntPtr.Zero);
            if (attempt.Succeeded)
            {
                if (attempt.CompletionId != 0)
                {
                    var failure = CreateProtocolFailure();
                    entry?.AbortBeforeNativeWait(failure);
                    throw failure;
                }

                Task admitted = Task.CompletedTask;
                if (entry is not null)
                {
                    entry.CompleteInitialSuccess();
                    admitted = entry.Task;
                }
                return new SendSubmission(SubmitResult.Ok, admitted);
            }

            if (IsWritableWait(attempt))
            {
                if (!hasPublicOwner)
                {
                    var failure = new ZlinkSubmitException(
                        SubmitResult.InvalidState);
                    entry?.AbortBeforeNativeWait(failure);
                    throw failure;
                }
                Message[]? retained = null;
                try
                {
                    // Core retains only the token. Take a shared zlink_msg
                    // snapshot only after rejection, then consume the caller's
                    // messages once ownership has moved to this operation.
                    retained = RequestReplySupport.CloneParts(parts);
                    RequestReplySupport.ConsumeParts(parts);
                    entry!.Arm(attempt.CompletionId, retained);
                }
                catch (Exception exception)
                {
                    entry!.ArmFailed(attempt.CompletionId, retained, exception);
                    throw;
                }
                return new SendSubmission(SubmitResult.Backpressured,
                    entry.Task);
            }

            var submitFailure = attempt.CreateFailure();
            entry?.AbortBeforeNativeWait(submitFailure);
            throw submitFailure;
        }
        catch
        {
            // No submission was returned; its private completion faults have no caller.
            _ = entry?.Task.Exception;
            throw;
        }
    }

    internal void Send(RoutingId? target, IReadOnlyList<Message> parts)
    {
        _handle.EnsureSubmitOpen();
        ValidateSend(parts);
        var attempt = SubmitSend(target, parts, 0, IntPtr.Zero);
        if (!attempt.Succeeded)
            throw attempt.CreateFailure();
        if (attempt.CompletionId != 0)
            throw CreateProtocolFailure();
    }

    internal RequestSubmission RequestAsync(RoutingId? target,
        IReadOnlyList<Message> parts, uint timeoutMs,
        CancellationToken cancellationToken)
    {
        RequestReplySupport.EnsureParts(parts, nameof(parts));
        cancellationToken.ThrowIfCancellationRequested();
        _handle.EnsureSubmitOpen();
        EnsurePublicOwner();

        var entry = new RequestCompletionEntry(this, target, timeoutMs,
            cancellationToken);
        try
        {
            Register(entry);
            var attempt = SubmitRequest(target, parts, timeoutMs, DontWait,
                entry.Context);
            if (attempt.Succeeded)
            {
                if (attempt.CompletionId == 0)
                {
                    var failure = CreateProtocolFailure();
                    entry.AbortBeforeNativeWait(failure);
                    throw failure;
                }

                entry.PublishRequest(attempt.CompletionId);
                return new RequestSubmission(SubmitResult.Ok,
                    entry.Admitted, entry.Task);
            }

            if (IsWritableWait(attempt))
            {
                Message[]? retained = null;
                try
                {
                    // Core retains only the token. Snapshot the request only
                    // after refusal so the admitted path remains unchanged.
                    entry.PrepareAdmissionWait();
                    retained = RequestReplySupport.CloneParts(parts);
                    RequestReplySupport.ConsumeParts(parts);
                    entry.Arm(attempt.CompletionId, retained);
                }
                catch (Exception exception)
                {
                    entry.ArmFailed(attempt.CompletionId, retained, exception);
                    throw;
                }
                return new RequestSubmission(SubmitResult.Backpressured,
                    entry.Admitted, entry.Task);
            }

            var submitFailure = attempt.CreateFailure();
            entry.AbortBeforeNativeWait(submitFailure);
            throw submitFailure;
        }
        catch
        {
            // No submission was returned; its private completion faults have no caller.
            _ = entry.Admitted.Exception;
            _ = entry.Task.Exception;
            throw;
        }
    }

    internal IReadOnlyList<Message> Request(RoutingId? target,
        IReadOnlyList<Message> parts, uint timeoutMs)
    {
        RequestReplySupport.EnsureParts(parts, nameof(parts));
        _handle.EnsureSubmitOpen();
        var entry = new RequestCompletionEntry(this, target, timeoutMs);
        try
        {
            Register(entry);
            var attempt = SubmitRequest(target, parts, timeoutMs, 0,
                entry.Context);
            if (!attempt.Succeeded)
            {
                var submitFailure = attempt.CreateFailure();
                entry.AbortBeforeNativeWait(submitFailure);
                throw submitFailure;
            }
            if (attempt.CompletionId == 0)
            {
                var failure = CreateProtocolFailure();
                entry.AbortBeforeNativeWait(failure);
                throw failure;
            }
            entry.PublishRequest(attempt.CompletionId);
            DrainInline(entry);
            return entry.Task.GetAwaiter().GetResult();
        }
        catch
        {
            _ = entry.Task.Exception;
            throw;
        }
    }

    internal void Reply(RoutingId target, ReplyToken replyToken,
        IReadOnlyList<Message> parts)
    {
        _handle.EnsureSubmitOpen();
        var submitter = new ReplyMessageSubmitter
        {
            Target = target,
            ReplyToken = replyToken.Value
        };
        RequestReplySupport.SubmitPreservingOnFailure(_handle, parts, ref submitter);
    }

    // Like send and request, synchronous reply keeps its native arguments on
    // the stack. The submitter never escapes SubmitPreservingOnFailure.
    private struct ReplyMessageSubmitter : INativeMessageSubmitter<ReplyMessageSubmitter>
    {
        internal RoutingId Target;
        internal ulong ReplyToken;

        public static int Submit(ref ReplyMessageSubmitter self,
            IntPtr handle, Span<ZlinkMsg> parts)
        {
            var target = self.Target.ToNative();
            return NativeMethods.zlink_reply(handle, ref target,
                self.ReplyToken, ref parts[0], (nuint)parts.Length);
        }
    }

    // A poller owns its registration across Wait calls. Only a blocking
    // request competing with another drain needs a turn.
    private static readonly object Inline = new();
    // Each public registration has an idle and a draining role. A new
    // registration can take over only after the active consumer hands off.
    private sealed class PublicRegistration
    {
        internal readonly object Owner;
        internal readonly Transferring Active;

        internal PublicRegistration(object owner)
        {
            Owner = owner;
            Active = new Transferring(this);
        }
    }

    private sealed class Transferring(PublicRegistration registration)
    {
        internal readonly PublicRegistration Registration = registration;
    }

    private object? _consumer;
    private Turn? _incoming;
    private Turn? _ready;

    private sealed class Turn
    {
        internal Turn? Next;
        internal bool Public;
        internal readonly ManualResetEvent Signal = new(false);
        private int _claimed;
        internal bool Granted { get; private set; }

        internal bool Wake(bool grant)
        {
            if (Interlocked.Exchange(ref _claimed, 1) != 0)
                return false;
            Granted = grant;
            Signal.Set();
            return true;
        }
    }

    private void Enqueue(Turn turn)
    {
        Turn? head;
        do
        {
            head = Volatile.Read(ref _incoming);
            turn.Next = head;
        } while (Interlocked.CompareExchange(ref _incoming, turn, head) != head);
        // Idle publication can race the last empty exchange.
        if (Interlocked.CompareExchange(ref _consumer, Inline, null) is null)
            HandOff();
    }

    private void HandOff()
    {
        do
        {
            while (true)
            {
                if (_ready is null)
                {
                    var batch = Interlocked.Exchange(ref _incoming, null);
                    while (batch is not null)
                    {
                        var next = batch.Next;
                        batch.Next = _ready;
                        _ready = batch;
                        batch = next;
                    }
                }
                if (_ready is not { } turn)
                    break;
                _ready = turn.Next;
                turn.Next = null;
                if (turn.Wake(true))
                    return;
            }
            while (true)
            {
                var role = Volatile.Read(ref _consumer);
                if (role is Transferring transfer)
                {
                    if (Interlocked.CompareExchange(ref _consumer, transfer.Registration, role) == role)
                        return;
                }
                else if (Interlocked.CompareExchange(ref _consumer, null, role) == role)
                    break;
            }
        } while (Volatile.Read(ref _incoming) is not null &&
            Interlocked.CompareExchange(ref _consumer, Inline, null) is null);
    }

    private static PublicRegistration? Registration(object? role) =>
        role is Transferring transfer ? transfer.Registration : role as PublicRegistration;

    // Core already accepted the change. The identity belongs to the native
    // poller lifetime, so a retired poller cannot drop a newer registration.
    internal void PublishPublic(object owner)
    {
        var registration = new PublicRegistration(owner);
        while (true)
        {
            var role = Volatile.Read(ref _consumer);
            if (Registration(role)?.Owner == owner)
                return;
            object replacement = role == Inline || role is Transferring
                ? registration.Active : registration;
            if (Interlocked.CompareExchange(ref _consumer, replacement, role) == role)
                return;
        }
    }

    internal void ReleasePublic(object owner)
    {
        while (true)
        {
            var role = Volatile.Read(ref _consumer);
            if (Registration(role)?.Owner != owner)
                return;
            if (Interlocked.CompareExchange(ref _consumer, Inline, role) != role)
                continue;
            WakePublicWaiters();
            if (role is not Transferring)
                HandOff();
            return;
        }
    }

    private void WakePublicWaiters() => ForEachSlot(false, static entry =>
    {
        if (entry is RequestCompletionEntry request)
            request.WakePublicWaiter();
    });

    internal readonly struct ReplyResult(
        TaskCompletionSource<IReadOnlyList<Message>> source, IReadOnlyList<Message> parts)
    {
        internal void Publish()
        {
            if (!source.TrySetResult(parts))
                RequestReplySupport.DisposeParts(parts);
        }
    }

    // One native ready set owns these publications until Wait leaves the
    // event loop, even on failure. The default value publishes inline drains
    // immediately. Blocking callers never wait for unrelated sockets.
    internal readonly struct ReplyBatch(List<ReplyResult> storage, int ready) : IDisposable
    {
        private readonly List<ReplyResult>? _results = ready > 1 ? storage : null;

        internal void Reserve() => _results?.EnsureCapacity(_results.Count + 1);

        internal void Complete(ReplyResult result, bool asynchronous)
        {
            if (asynchronous && _results is not null)
                _results.Add(result);
            else
                result.Publish();
        }

        public void Dispose()
        {
            if (_results is not { Count: > 0 })
                return;

            // Each result has already left its socket registry. A publishing
            // failure must not strand the remaining tasks or their parts.
            List<Exception>? failures = null;
            foreach (var reply in _results)
            {
                try { reply.Publish(); }
                catch (Exception error) { (failures ??= new()).Add(error); }
            }
            _results.Clear();
            if (failures is not null)
                throw new AggregateException(failures);
        }
    }

    internal CompletionDrainResult Drain(object owner, ReplyBatch replies)
    {
        if (Volatile.Read(ref _closed) != 0 ||
            Volatile.Read(ref _consumer) is not PublicRegistration registration ||
            registration.Owner != owner ||
            Interlocked.CompareExchange(ref _consumer, registration.Active, registration) != registration)
            return default;
        try
        {
            return DrainCore(replies);
        }
        finally
        {
            HandOff();
        }
    }

    internal void FailPublicWaitTerminated() => _handle.OnContextTermination(this);

    private CompletionDrainResult DrainCore(ReplyBatch replies = default)
    {
        var processed = 0;
        while (true)
        {
            ZlinkCompletion completion = default;
            completion.StructSize = checked(
                (uint)Marshal.SizeOf<ZlinkCompletion>());
            var rc = ReceiveCompletion(ref completion, DontWait);
            if (rc is null)
                return new CompletionDrainResult(processed);
            if ((RecvResult)rc == RecvResult.NoData)
            {
                // Core's part contract requires draining to NO_DATA before
                // retrying. A retry may publish another WRITABLE immediately;
                // it belongs to a subsequent drain, never this one.
                if (_retries is { Count: > 0 })
                {
                    try
                    {
                        foreach (var retry in _retries)
                            retry.Retry();
                    }
                    finally
                    {
                        _retries.Clear();
                    }
                }
                return new CompletionDrainResult(processed);
            }
            if ((RecvResult)rc != RecvResult.Ok)
            {
                FailDrainWaits((RecvResult)rc);
                _retries?.Clear();
                throw ZlinkException.CreateRecvException((RecvResult)rc);
            }

            Capture(ref completion, replies);
            processed++;
        }
    }

    private int? ReceiveCompletion(ref ZlinkCompletion completion, int flags)
    {
        // Close owns the next outcome. A public drain must preserve POLLERR
        // and cannot treat a skipped receive as NO_DATA or retry a request.
        if (!_handle.TryReserve())
            return null;
        try
        {
            return NativeMethods.zlink_completion_recv(_handle.NativeHandle,
                ref completion, flags);
        }
        finally
        {
            _handle.Release();
        }
    }

    private void Capture(ref ZlinkCompletion completion, ReplyBatch replies = default)
    {
        var entry = Find(completion.UserContext);
        if (entry is null)
            NativeMethods.zlink_completion_close(ref completion);
        else
            entry.Capture(ref completion, replies);
    }

    private void ValidateSend(IReadOnlyList<Message> parts)
    {
        RequestReplySupport.EnsureParts(parts, nameof(parts));
        if (_socketType == SocketType.Stream && parts.Count != 1)
            throw new ArgumentException(
                "STREAM sends contain exactly one message part.", nameof(parts));
    }

    // Supported platforms are 64-bit only (doc/building/platforms.ko.md).
    // - Context key: (generation << 24) | index  (generation in [1, 2^40 - 1], never 0)
    // - Free head:   (tag << 24) | (index + 1)   (low 24 bits == 0 means empty)
    // Segments 0..17 hold 64 << s slots each, totaling (64 << 18) - 64 = 16,777,152
    // slots, so every valid (index + 1) fits in 24 bits with 0 reserved for empty.
    private const int IndexBits = 24;
    private const int GenerationBits = 64 - IndexBits;
    private const int TagBits = 64 - IndexBits;
    private const ulong IndexMask = (1UL << IndexBits) - 1;
    private const ulong GenerationMask = (1UL << GenerationBits) - 1;
    private const ulong TagStep = 1UL << IndexBits;
    private const int FirstSegmentShift = 6;
    private const int FirstSegment = 1 << FirstSegmentShift;
    private const int MaxSegmentCount = 18;

    private struct Slot
    {
        internal CompletionEntry? Entry;
        internal ulong Generation;
        internal uint NextFree;
    }

    private readonly int _segmentCount;
    private readonly int _slotLimit;
    // Segments grow geometrically (64, 128, 256, ...) and stay fixed for the
    // owner lifetime, so readers index directly with zero RMW.
    private readonly Slot[]?[] _segments = new Slot[]?[MaxSegmentCount];
    // Monotonic bump counter for never-used slots in [0, _slotLimit].
    private int _allocated;
    // Tagged free slot stack: (40-bit tag << 24) | (index + 1); low 24 bits == 0 is empty.
    private long _free;
    private int _closed;
    // Test-only hooks for deterministic interleaving and allocation-failure tests.
    private Action? _beforePopFreeCas;
    private Action? _afterPopFreeEmpty;
    private Action<int>? _beforeSegmentAllocate;

    private static int SlotLimitFor(int segments) =>
        (FirstSegment << segments) - FirstSegment;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int SegmentOf(int index, out int offset)
    {
        if ((uint)index < FirstSegment)
        {
            offset = index;
            return 0;
        }
        var position = (uint)index + FirstSegment;
        var segment = (31 - BitOperations.LeadingZeroCount(position)) - FirstSegmentShift;
        offset = (int)(position - ((uint)FirstSegment << segment));
        return segment;
    }

    private static int SegmentOfIndex(int index) => SegmentOf(index, out _);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong NextGeneration(ulong current)
    {
        var next = (current + 1UL) & GenerationMask;
        return next != 0UL ? next : 1UL;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static IntPtr EncodeKey(ulong generation, int index) =>
        unchecked((IntPtr)((generation << IndexBits) | (uint)index));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool DecodeKey(IntPtr key, int slotLimit, out int index)
    {
        var raw = unchecked((ulong)key);
        if ((raw >> IndexBits) == 0UL)
        {
            index = 0;
            return false;
        }
        index = (int)(raw & IndexMask);
        return (uint)index < (uint)slotLimit;
    }

    private void AdvanceFreeTagForTest(ulong delta)
    {
        var head = unchecked((ulong)Volatile.Read(ref _free));
        while (true)
        {
            var next = ((head & ~IndexMask) + (delta << IndexBits)) | (head & IndexMask);
            var witnessed = unchecked((ulong)Interlocked.CompareExchange(
                ref _free, unchecked((long)next), unchecked((long)head)));
            if (witnessed == head)
                return;
            head = witnessed;
        }
    }

    private Slot[] EnsureSegment(int segment)
    {
        var slots = Volatile.Read(ref _segments[segment]);
        if (slots is not null)
            return slots;
        _beforeSegmentAllocate?.Invoke(segment);
        var fresh = new Slot[FirstSegment << segment];
        return Interlocked.CompareExchange(ref _segments[segment], fresh, null) ?? fresh;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int TryPopFree(out Slot[]? slots, out int offset)
    {
        var head = unchecked((ulong)Volatile.Read(ref _free));
        while (true)
        {
            var encoded = (uint)(head & IndexMask);
            if (encoded == 0)
            {
                slots = null;
                offset = 0;
                return -1;
            }
            var index = (int)(encoded - 1);
            var segment = SegmentOf(index, out offset);
            var segSlots = Volatile.Read(ref _segments[segment])!;
            var nextEncoded = Volatile.Read(ref segSlots[offset].NextFree);
            var next = ((head & ~IndexMask) + TagStep) | nextEncoded;
            _beforePopFreeCas?.Invoke();
            var witnessed = unchecked((ulong)Interlocked.CompareExchange(
                ref _free, unchecked((long)next), unchecked((long)head)));
            if (witnessed == head)
            {
                slots = segSlots;
                return index;
            }
            head = witnessed;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void PushFree(int index, ref Slot slot)
    {
        var head = unchecked((ulong)Volatile.Read(ref _free));
        while (true)
        {
            Volatile.Write(ref slot.NextFree, (uint)(head & IndexMask));
            var next = ((head & ~IndexMask) + TagStep) | (uint)(index + 1);
            var witnessed = unchecked((ulong)Interlocked.CompareExchange(
                ref _free, unchecked((long)next), unchecked((long)head)));
            if (witnessed == head)
                return;
            head = witnessed;
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private int ReserveSlotSlow(out Slot[] slots, out int offset)
    {
        while (true)
        {
            _afterPopFreeEmpty?.Invoke();
            var current = Volatile.Read(ref _allocated);
            if (current >= _slotLimit)
            {
                // Re-check the free stack after observing the allocation limit
                // so a concurrent release is not rejected as OutOfMemory.
                var popped = TryPopFree(out var poppedSlots, out offset);
                if (popped >= 0)
                {
                    slots = poppedSlots!;
                    return popped;
                }
                throw new ZlinkSubmitException(SubmitResult.OutOfMemory, ErrorCode.ENoMem);
            }
            // Install the backing segment before advancing _allocated so an
            // allocation failure never orphans the slot index.
            var targetSegment = SegmentOf(current, out offset);
            slots = EnsureSegment(targetSegment);
            if (Interlocked.CompareExchange(ref _allocated, current + 1, current) == current)
                return current;
            var retryPop = TryPopFree(out var retrySlots, out offset);
            if (retryPop >= 0)
            {
                slots = retrySlots!;
                return retryPop;
            }
        }
    }

    [DoesNotReturn]
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowTerminated() =>
        throw new ZlinkSubmitException(SubmitResult.Terminated, (int)ErrorCode.EShutdown);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private CompletionEntry? Find(IntPtr context)
    {
        if (Volatile.Read(ref _closed) != 0 ||
            !DecodeKey(context, _slotLimit, out var index))
            return null;
        var segment = SegmentOf(index, out var offset);
        var slots = Volatile.Read(ref _segments[segment]);
        if (slots is null)
            return null;
        var entry = Volatile.Read(ref slots[offset].Entry);
        return entry is not null && entry.Context == context ? entry : null;
    }

    private void Register(CompletionEntry entry)
    {
        _handle.EnsureSubmitOpen();
        if (Volatile.Read(ref _closed) != 0)
            ThrowTerminated();

        var index = TryPopFree(out var slots, out var offset);
        if (index < 0)
            index = ReserveSlotSlow(out slots, out offset);
        ref var slot = ref slots![offset];
        var generation = NextGeneration(slot.Generation);
        slot.Generation = generation;
        entry.SlotSegment = slots;
        entry.Context = EncodeKey(generation, index);
        Volatile.Write(ref slot.Entry, entry);
        Interlocked.MemoryBarrier();

        try
        {
            _handle.EnsureSubmitOpen();
            if (Volatile.Read(ref _closed) != 0)
                ThrowTerminated();
            entry.Start();
        }
        catch
        {
            Remove(entry);
            throw;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void Remove(CompletionEntry entry)
    {
        var slots = entry.SlotSegment;
        if (slots is null)
            return;
        var index = (int)(unchecked((ulong)entry.Context) & IndexMask);
        var offset = index - (slots.Length - FirstSegment);
        ref var slot = ref slots[offset];
        if (Interlocked.CompareExchange(ref slot.Entry, null, entry) == entry)
            PushFree(index, ref slot);
    }

    private void ForEachSlot(bool detach, Action<CompletionEntry> action)
    {
        var remaining = Volatile.Read(ref _allocated);
        for (var s = 0; s < _segmentCount && remaining > 0; s++)
        {
            var size = FirstSegment << s;
            var count = remaining < size ? remaining : size;
            remaining -= count;
            var slots = Volatile.Read(ref _segments[s]);
            if (slots is null)
                continue;
            for (var i = 0; i < count; i++)
            {
                var entry = detach
                    ? Interlocked.Exchange(ref slots[i].Entry, null)
                    : Volatile.Read(ref slots[i].Entry);
                if (entry is not null)
                    action(entry);
            }
        }
    }

    internal void CompleteClose()
    {
        Interlocked.Exchange(ref _closed, 1);
        ForEachSlot(true, static entry => entry.FailLifecycle());
    }

    private void FailDrainWaits(RecvResult result)
    {
        if (result == RecvResult.Terminated)
        {
            CompleteClose();
            return;
        }
        ForEachSlot(false, static entry => entry.FailDrainWait());
    }

    private bool HasPublicOwner() =>
        Registration(Volatile.Read(ref _consumer)) is not null;

    private void EnsurePublicOwner()
    {
        if (!HasPublicOwner())
            throw new ZlinkSubmitException(SubmitResult.InvalidState);
    }

    private SubmitAttempt SubmitSend(RoutingId? target,
        IReadOnlyList<Message> parts, int flags, IntPtr userContext)
    {
        var submitter = new SendMessageSubmitter
        {
            Target = target,
            Flags = flags,
            Context = userContext,
            TrackCompletion = flags == DontWait
        };
        try
        {
            var (result, errno) = RequestReplySupport.TrySubmitPreservingOnFailure(
                _handle, parts, ref submitter);
            return SubmitAttempt.FromNative(submitter.CompletionId, result, errno);
        }
        catch (Exception exception)
        {
            return new SubmitAttempt(submitter.CompletionId, default, 0,
                exception);
        }
    }

    private unsafe struct SendMessageSubmitter : INativeMessageSubmitter<SendMessageSubmitter>
    {
        internal IntPtr Context;
        internal RoutingId? Target;
        internal bool TrackCompletion;
        internal int Flags;
        internal ulong CompletionId;

        public static int Submit(ref SendMessageSubmitter self,
            IntPtr handle, Span<ZlinkMsg> parts)
        {
            var target = self.Target.HasValue ? self.Target.Value.ToNative() : default;
            fixed (ulong* id = &self.CompletionId)
            {
                var idOut = self.TrackCompletion ? id : null;
                return self.Target.HasValue
                    ? NativeMethods.zlink_send_rid(handle,
                        ref target, ref parts[0], (nuint)parts.Length,
                        self.Flags, self.Context, idOut)
                    : NativeMethods.zlink_send(handle,
                        ref parts[0], (nuint)parts.Length, self.Flags,
                        self.Context, idOut);
            }
        }
    }

    private SubmitAttempt SubmitRequest(RoutingId? target,
        IReadOnlyList<Message> parts, uint timeoutMs, int flags,
        IntPtr userContext)
    {
        var submitter = new RequestMessageSubmitter
        {
            Target = target,
            Flags = flags,
            TimeoutMs = timeoutMs,
            Context = userContext
        };
        try
        {
            var (result, errno) = RequestReplySupport.TrySubmitPreservingOnFailure(
                _handle, parts, ref submitter);
            return SubmitAttempt.FromNative(submitter.CompletionId, result, errno);
        }
        catch (Exception exception)
        {
            return new SubmitAttempt(submitter.CompletionId, default, 0,
                exception);
        }
    }

    private unsafe struct RequestMessageSubmitter : INativeMessageSubmitter<RequestMessageSubmitter>
    {
        internal IntPtr Context;
        internal RoutingId? Target;
        internal int Flags;
        internal uint TimeoutMs;
        internal ulong CompletionId;

        public static int Submit(ref RequestMessageSubmitter self,
            IntPtr handle, Span<ZlinkMsg> parts)
        {
            var target = self.Target.HasValue ? self.Target.Value.ToNative() : default;
            fixed (ulong* id = &self.CompletionId)
                return NativeMethods.zlink_request(handle,
                    self.Target.HasValue ? &target : null, ref parts[0], (nuint)parts.Length,
                    self.Flags, self.TimeoutMs, self.Context, id);
        }
    }

    private static bool IsWritableWait(SubmitAttempt attempt) =>
        attempt.CompletionId != 0 && attempt.Result == SubmitResult.Backpressured;

    private static ZlinkSubmitException CreateProtocolFailure() =>
        new(SubmitResult.InternalError, (int)ErrorCode.EProto);

    private static ZlinkSubmitException CreateWritableFailure(
        ZlinkCompletion completion) => completion.SendResult switch
    {
        ZlinkSendCompleteResult.NotFound =>
            new ZlinkSubmitException(SubmitResult.NotFound,
                completion.SendTerminalErrno),
        ZlinkSendCompleteResult.NotConnected =>
            new ZlinkSubmitException(SubmitResult.NotConnected,
                completion.SendTerminalErrno),
        _ => CreateProtocolFailure()
    };

    private void DrainInline(RequestCompletionEntry entry)
    {
        while (true)
        {
            if (entry.Task.IsCompleted)
                return;
            var previous = Interlocked.CompareExchange(ref _consumer, Inline, null);
            if (previous is null)
                break;
            var turn = new Turn();
            using var signal = turn.Signal;
            entry.WaitForTurn(turn, previous != Inline);
            if (previous == Inline)
                Enqueue(turn);
            else if (Volatile.Read(ref _consumer) != previous)
                turn.Wake(false);
            signal.WaitOne();
            if (turn.Granted)
                break;
        }
        try
        {
            while (!entry.Task.IsCompleted)
            {
                ZlinkCompletion completion = default;
                completion.StructSize = checked(
                    (uint)Marshal.SizeOf<ZlinkCompletion>());
                var rc = ReceiveCompletion(ref completion, 0) ?? (int)RecvResult.Terminated;
                if ((RecvResult)rc == RecvResult.NoData)
                    continue;
                if ((RecvResult)rc != RecvResult.Ok)
                {
                    FailDrainWaits((RecvResult)rc);
                    throw ZlinkException.CreateRecvException((RecvResult)rc);
                }
                Capture(ref completion);
                DrainCore();
            }
        }
        finally
        {
            HandOff();
        }
    }

    private readonly record struct SubmitAttempt(
        ulong CompletionId, SubmitResult Result, int NativeErrno,
        Exception? ManagedFailure = null)
    {
        internal static SubmitAttempt FromNative(
            ulong completionId, SubmitResult result, int nativeErrno)
        {
            var attempt = new SubmitAttempt(completionId, result, nativeErrno);
            return IsWritableWait(attempt) && nativeErrno != (int)ErrorCode.EAgain
                ? new SubmitAttempt(0, SubmitResult.InternalError, (int)ErrorCode.EProto)
                : attempt;
        }

        internal bool Succeeded => Result == SubmitResult.Ok && ManagedFailure is null;

        internal Exception CreateFailure() =>
            ManagedFailure ?? (Result == SubmitResult.Ok
                ? CreateProtocolFailure()
                : new ZlinkSubmitException(Result, NativeErrno));
    }

    // Only the attempt owner writes the token and staging. The low byte
    // describes its phase and claims. Each new attempt advances the epoch.
    private abstract class CompletionEntry(CompletionOwner owner, RoutingId? target,
        CancellationToken cancellation)
    {
        private const long Ready = 0, Calling = 1, Admitting = 2, Writable = 3,
            Reply = 4, Queued = 5, Detached = 6, Terminal = 7;
        private const long Phase = 15, Cancelled = 16, Ending = 32, Next = 64;
        private long _state;
        private ulong _id;
        protected Message[]? _retained;
        private CancellationTokenRegistration _registration;
        private Turn? _joiners;

        internal Slot[]? SlotSegment;

        public IntPtr Context { get; set; }
        protected CancellationToken Cancellation => cancellation;
        protected abstract void Settle(Exception? failure, bool cancelled,
            IReadOnlyList<Message>? parts, ReplyBatch replies);
        protected virtual void Admit() { }
        protected abstract SubmitAttempt Submit(CompletionOwner socket,
            RoutingId? destination, Message[] parts);

        internal void Start()
        {
            if (cancellation.CanBeCanceled)
                _registration = cancellation.UnsafeRegister(
                    static state => ((CompletionEntry)state!).Stop(true), this);
            if (Interlocked.CompareExchange(ref _state, Calling, Ready) == Ready)
                return;
            // Register can invoke the callback before returning its handle.
            _registration.Unregister();
            cancellation.ThrowIfCancellationRequested();
            throw Shutdown(false);
        }

        private static Exception Shutdown(bool admitted) => admitted
            ? new ZlinkRequestException(RequestResult.Terminated)
            : new ZlinkSubmitException(SubmitResult.Terminated, (int)ErrorCode.EShutdown);

        private bool Change(long state, long phase) =>
            Interlocked.CompareExchange(ref _state, (state & ~(Next - 1)) | phase, state) == state;

        private void ReleaseStaging()
        {
            if (_retained is not { } parts)
                return;
            _retained = null;
            RequestReplySupport.DisposeParts(parts);
        }

        private void Finish(Exception? failure, bool cancelled = false,
            IReadOnlyList<Message>? parts = null, bool detached = false,
            ReplyBatch replies = default)
        {
            _registration.Unregister();
            ReleaseStaging();
            if (!detached)
                owner.Remove(this);
            Settle(failure, cancelled, parts, replies);
        }

        // The initial submitter observes private faults in its catch block.
        // A retry reports the same failure through the published tasks.
        internal void AbortBeforeNativeWait(Exception failure) =>
            Publish(Terminal, 0, failure);

        internal void CompleteInitialSuccess() => Publish(Terminal, 0);
        internal void PublishRequest(ulong id) => Publish(Reply, id);

        internal void Arm(ulong token, Message[] retained)
        {
            _retained = retained;
            Publish(Writable, token);
        }

        internal void ArmFailed(ulong token, Message[]? retained, Exception failure)
        {
            _retained = retained;
            Publish(Detached, token, failure);
        }

        private void Publish(long next, ulong id, Exception? failure = null)
        {
            _id = id;
            while (true)
            {
                var state = Volatile.Read(ref _state);
                var cancelled = (state & Cancelled) != 0 && failure is null;
                var ending = (state & Ending) != 0;
                if (next == Reply && (state & Phase) == Calling && !cancelled)
                {
                    // Admission is irrevocable before a reply can be taken.
                    if (!Change(state, Admitting | (state & Ending)))
                        continue;
                    ReleaseStaging();
                    Admit();
                    continue;
                }

                var destination = next == Terminal || ending ? Terminal
                    : cancelled ? Detached : next;
                if (!Change(state, destination))
                    continue;
                if (destination is Terminal or Detached)
                {
                    if (ending && next != Terminal && !cancelled)
                        failure ??= Shutdown(next == Reply);
                    Finish(failure, cancelled, detached: destination == Detached);
                }
                SignalJoiners();
                return;
            }
        }

        private void SignalJoiners()
        {
            if (Volatile.Read(ref _joiners) is null)
                return;
            var head = Interlocked.Exchange(ref _joiners, null);
            while (head is not null)
            {
                var next = head.Next;
                head.Next = null;
                head.Wake(true);
                head = next;
            }
        }

        private long Join()
        {
            var state = Volatile.Read(ref _state);
            if ((state & Phase) is not (Calling or Admitting))
                return state;
            while (true)
            {
                var turn = new Turn();
                using var signal = turn.Signal;
                Turn? head;
                do
                {
                    head = Volatile.Read(ref _joiners);
                    turn.Next = head;
                } while (Interlocked.CompareExchange(ref _joiners, turn, head) != head);
                state = Volatile.Read(ref _state);
                if ((state & Phase) is not (Calling or Admitting))
                {
                    SignalJoiners();
                    signal.WaitOne();
                    return state;
                }
                signal.WaitOne();
                state = Volatile.Read(ref _state);
                if ((state & Phase) is not (Calling or Admitting))
                    return state;
            }
        }

        internal void FailLifecycle() => Stop(false);

        private void Stop(bool cancel)
        {
            while (true)
            {
                var state = Volatile.Read(ref _state);
                var phase = state & Phase;
                if (phase == Terminal || (state & Ending) != 0 ||
                    (cancel && ((state & Cancelled) != 0 || phase == Detached)))
                    return;
                if (phase is Calling or Admitting)
                {
                    var claim = state | (cancel ? Cancelled : Ending);
                    if (Interlocked.CompareExchange(ref _state, claim, state) == state)
                        return;
                    continue;
                }
                var keep = cancel && phase is Writable or Reply;
                if (!Change(state, keep ? Detached : Terminal))
                    continue;
                if (phase is not (Ready or Detached))
                    Finish(cancel ? null : Shutdown(phase == Reply), cancel, detached: keep);
                else
                    owner.Remove(this);
                return;
            }
        }

        internal void FailDrainWait()
        {
            var state = Volatile.Read(ref _state);
            var phase = state & Phase;
            if (phase is not (Queued or Writable or Reply))
                return;
            var keep = phase != Queued;
            if (Change(state, keep ? Detached : Terminal))
                Finish(phase == Writable && this is SendCompletionEntry
                    ? new ZlinkSubmitException(SubmitResult.InternalError)
                    : StateFailure(phase), detached: keep);
        }

        private static Exception StateFailure(long phase) => phase == Reply
            ? new ZlinkRequestException(RequestResult.InternalError)
            : CreateProtocolFailure();

        internal void Capture(ref ZlinkCompletion completion, ReplyBatch replies)
        {
            long state;
            long phase;
            bool match;
            Exception? failure = null;
            IReadOnlyList<Message>? parts = null;
            try
            {
                state = Join();
                phase = state & Phase;
                match = completion.CompletionId == _id;
                if (phase is Writable or Reply)
                {
                    if (!match || completion.UserContext != Context ||
                        completion.Kind != (phase == Reply ? CompletionKind.Request : CompletionKind.Writable))
                        failure = StateFailure(phase);
                    else if (phase == Reply)
                    {
                        if (completion.RequestResult != RequestResult.Ok)
                            failure = new ZlinkRequestException(completion.RequestResult);
                        else
                        {
                            try
                            {
                                // Reserve storage before moving parts or claiming Terminal.
                                // A failed allocation still follows normal record cleanup.
                                replies.Reserve();
                                parts = MoveReply(ref completion);
                            }
                            catch (Exception exception) { failure = exception; }
                        }
                    }
                    else if (completion.SendResult != ZlinkSendCompleteResult.Admitted)
                        failure = CreateWritableFailure(completion);
                    else if (completion.SendTerminalErrno != 0 || _retained is null)
                        failure = CreateProtocolFailure();
                }
            }
            finally
            {
                NativeMethods.zlink_completion_close(ref completion);
            }

            if (phase is Writable or Reply)
            {
                var retry = phase == Writable && failure is null;
                if (Change(state, !match ? Detached : retry ? Queued : Terminal))
                {
                    if (retry)
                        (owner._retries ??= new List<CompletionEntry>()).Add(this);
                    else
                        Finish(failure, parts: parts, detached: !match, replies: replies);
                    return;
                }
                if (parts is not null)
                    RequestReplySupport.DisposeParts(parts);
                state = Volatile.Read(ref _state);
            }
            if (match && (state & Phase) == Detached && Change(state, Terminal))
                owner.Remove(this);
        }

        internal void Retry()
        {
            var state = Volatile.Read(ref _state);
            if ((state & Phase) != Queued ||
                Interlocked.CompareExchange(ref _state, state - Queued + Next + Calling, state) != state)
                return;
            var attempt = Submit(owner, target, _retained!);
            if (attempt.Succeeded && (attempt.CompletionId != 0) == (this is RequestCompletionEntry))
                Publish(attempt.CompletionId == 0 ? Terminal : Reply, attempt.CompletionId);
            else if (IsWritableWait(attempt))
                Publish(Writable, attempt.CompletionId);
            else
                AbortBeforeNativeWait(attempt.CreateFailure());
        }

        private static unsafe IReadOnlyList<Message> MoveReply(
            ref ZlinkCompletion completion)
        {
            var count = checked((int)completion.ReplyPartCount);
            if (count == 0)
                return Array.Empty<Message>();
            var result = new Message[count];
            var built = 0;
            try
            {
                for (var i = 0; i < count; i++)
                {
                    result[i] = Message.MoveFromNative(
                        ref completion.ReplyParts[i]);
                    built++;
                }
                return result;
            }
            catch
            {
                for (var i = 0; i < built; i++)
                    result[i].Dispose();
                throw;
            }
        }

    }

    private sealed class SendCompletionEntry(CompletionOwner owner, RoutingId? target,
        CancellationToken cancellation) : CompletionEntry(owner, target, cancellation)
    {
        private readonly TaskCompletionSource _completion = new(
            TaskCreationOptions.RunContinuationsAsynchronously);
        internal Task Task => _completion.Task;

        protected override SubmitAttempt Submit(CompletionOwner socket,
            RoutingId? destination, Message[] parts) =>
            socket.SubmitSend(destination, parts, DontWait, Context);

        protected override void Settle(Exception? failure, bool cancelled,
            IReadOnlyList<Message>? parts, ReplyBatch replies)
        {
            if (cancelled)
                _completion.TrySetCanceled(Cancellation);
            else if (failure is not null)
                _completion.TrySetException(failure);
            else
                _completion.TrySetResult();
        }
    }

    private sealed class RequestCompletionEntry : CompletionEntry
    {
        private static readonly TaskCompletionSource CompletedAdmission = CreateCompletedAdmission();
        private readonly uint _timeoutMs;
        private TaskCompletionSource? _admitted;
        private readonly TaskCompletionSource<IReadOnlyList<Message>> _reply = new(
            TaskCreationOptions.RunContinuationsAsynchronously);

        // Only async submissions expose an admission task. A blocking request
        // must wake its caller even when the public poller drains its reply.
        internal RequestCompletionEntry(CompletionOwner owner, RoutingId? target,
            uint timeoutMs) : base(owner, target, CancellationToken.None) => _timeoutMs = timeoutMs;

        internal RequestCompletionEntry(CompletionOwner owner, RoutingId? target,
            uint timeoutMs, CancellationToken cancellation) : base(owner, target, cancellation)
        {
            _timeoutMs = timeoutMs;
            // Cancellation in Calling can cancel Admitted before admission is published.
            _admitted = cancellation.CanBeCanceled
                ? new(TaskCreationOptions.RunContinuationsAsynchronously)
                : CompletedAdmission;
        }

        private static TaskCompletionSource CreateCompletedAdmission()
        {
            var admission = new TaskCompletionSource();
            admission.SetResult();
            return admission;
        }

        internal void PrepareAdmissionWait()
        {
            if (ReferenceEquals(_admitted, CompletedAdmission))
                _admitted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        internal Task Admitted => _admitted!.Task;
        internal Task<IReadOnlyList<Message>> Task => _reply.Task;

        protected override SubmitAttempt Submit(CompletionOwner socket,
            RoutingId? destination, Message[] parts) =>
            socket.SubmitRequest(destination, parts, _timeoutMs, DontWait, Context);

        private Turn? _blocking;

        internal void WaitForTurn(Turn turn, bool publicOwner)
        {
            turn.Public = publicOwner;
            Interlocked.Exchange(ref _blocking, turn);
            if (Task.IsCompleted)
                turn.Wake(false);
        }

        internal void WakePublicWaiter()
        {
            if (Volatile.Read(ref _blocking) is { Public: true } turn)
                turn.Wake(false);
        }

        protected override void Admit()
        {
            if (_admitted is { Task.IsCompleted: false })
                _admitted.TrySetResult();
        }

        protected override void Settle(Exception? failure, bool cancelled,
            IReadOnlyList<Message>? parts, ReplyBatch replies)
        {
            if (cancelled)
            {
                if (_admitted is { Task.IsCompleted: false })
                    _admitted.TrySetCanceled(Cancellation);
                _reply.TrySetCanceled(Cancellation);
            }
            else if (failure is not null)
            {
                // Reply exposes the same failure to callers that skip Admitted.
                if (_admitted is { Task.IsCompleted: false } && _admitted.TrySetException(failure))
                    _ = Admitted.Exception;
                _reply.TrySetException(failure);
            }
            else
                replies.Complete(new ReplyResult(_reply, parts!), _admitted is not null);
            if (_admitted is null)
                Interlocked.Exchange(ref _blocking, null)?.Wake(false);
        }
    }
}

internal readonly record struct CompletionDrainResult(int TotalCount);
