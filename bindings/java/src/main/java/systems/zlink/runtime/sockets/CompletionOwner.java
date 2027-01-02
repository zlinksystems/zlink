/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.sockets;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.sockets.CompletionKind;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.runtime.nativeapi.InternalAccess;
import systems.zlink.runtime.nativeapi.Native;
import systems.zlink.runtime.nativeapi.NativeErrno;
import systems.zlink.runtime.nativeapi.NativeLayouts;
import systems.zlink.runtime.nativeapi.NativeMessage;
import systems.zlink.runtime.nativeapi.NativeRoutingIds;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Duration;
import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;

/** Socket-local owner for Core pull completions and writable send retries. */
final class CompletionOwner implements AutoCloseable {
    private static final int SEND_ADMITTED = 0;
    private static final int SEND_NOT_FOUND = 801;
    private static final int SEND_NOT_CONNECTED = 802;
    private static final int RECV_DONT_WAIT = 1;
    private static final CompletionStage<Void> COMPLETED_ADMISSION =
        CompletableFuture.completedStage(null);
    private static final SendSubmission COMPLETED_SEND =
        new SendSubmissionValue(SubmitResult.OK, COMPLETED_ADMISSION);
    private static final SubmitAttempt IMMEDIATE_OK = new SubmitAttempt(SubmitResult.OK, 0, 0L);

    // Thread-local native headers never escape a submit/drain. Public messages
    // and stages retain their independent ownership and are not pooled here.
    private static final ThreadLocal<NativeScratch> NATIVE_SCRATCH =
        ThreadLocal.withInitial(NativeScratch::new);

    private static final class NativeScratch {
        private final Arena arena = Arena.ofAuto();
        final MemorySegment target = arena.allocate(
            NativeLayouts.ROUTING_ID_LAYOUT);
        final MemorySegment id = arena.allocate(ValueLayout.JAVA_LONG);
        final MemorySegment completion = arena.allocate(
            NativeLayouts.COMPLETION_LAYOUT);
        private MemorySegment parts = arena.allocate(
            2 * NativeLayouts.MESSAGE_LAYOUT.byteSize(),
            NativeLayouts.MESSAGE_LAYOUT.byteAlignment());

        NativeScratch() {
            // Failure leaves the output empty; close restores it after success.
            completion.set(ValueLayout.JAVA_INT,
                NativeLayouts.COMPLETION_STRUCT_SIZE_OFFSET,
                (int) NativeLayouts.COMPLETION_LAYOUT.byteSize());
        }

        MemorySegment parts(int count) {
            long bytes = Math.multiplyExact((long) count,
                NativeLayouts.MESSAGE_LAYOUT.byteSize());
            if (parts.byteSize() < bytes) {
                // A separate automatic arena lets an outgrown buffer be reclaimed.
                parts = Arena.ofAuto().allocate(bytes,
                    NativeLayouts.MESSAGE_LAYOUT.byteAlignment());
            }
            return parts;
        }
    }

    private final NativeSocketRuntime socket;
    private final SocketCore core;
    final Registry pending;
    private final ArrayDeque<Pending<?>> retries = new ArrayDeque<>();
    // Core grants the completion bit to one poller. Its old snapshot may
    // still be draining after a successful destroy and a new registration.
    // Each retained registration contributes two. The low bit belongs to
    // the single active drain, even if remove drops the last registration.
    private static final int ENDED = -2;
    private static final int INLINE = -1;
    private static final int DRAINING = 1;
    private static final int REGISTERED = 2;
    private final AtomicInteger consumer = new AtomicInteger();
    private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();
    private final CompletionStrand strand = new CompletionStrand();

    // Install before starting the consumer. The default observer has no
    // per-record counters, allocations or conditional callbacks.
    interface Observer {
        Observer NONE = new Observer() {};

        default void afterAdoption(List<Message> parts) {}
        default void recordClosed() {}
        default void beforeHandoff() {}
        default void beforeWaiterLink() {}
        default void beforePark() {}
    }

    Observer observer = Observer.NONE;

    CompletionOwner(NativeSocketRuntime socket, SocketCore core) {
        this(socket, core, Registry.MAX_SEGMENT_COUNT);
    }

    CompletionOwner(NativeSocketRuntime socket, SocketCore core, int maxSegments) {
        this.socket = Objects.requireNonNull(socket, "socket");
        this.core = Objects.requireNonNull(core, "core");
        this.pending = new Registry(maxSegments);
        CompletionWorkers.ensureStarted();
    }

    SendSubmission submitSend(RoutingId target, List<Message> parts) {
        MemorySegment handle = core.submitHandle();
        boolean hasPublicOwner = hasPublicOwner();
        Pending<Void> state = register(PendingKind.RETRY_SEND, target, 0);
        try {
            SubmitAttempt attempt = submitPartsAttempt(handle, target, parts,
                SendFlags.DONT_WAIT.value(), 0, state.context(), true, false, 0L);
            if (attempt.result() == SubmitResult.OK) {
                if (attempt.completionId() != 0L)
                    throw new ZlinkSubmitException(SubmitResult.INTERNAL_ERROR);
                closeParts(parts);
                state.finish(null, null, false);
                return COMPLETED_SEND;
            }
            if (!isWritableWait(attempt))
                throw submitFailure(attempt);
            if (!hasPublicOwner)
                throw new ZlinkSubmitException(SubmitResult.INVALID_STATE);
            state.stage(parts, attempt.completionId());
            return new SendSubmissionValue(SubmitResult.BACKPRESSURED, state.admitted);
        } catch (RuntimeException | Error failure) {
            state.finish(null, failure, false);
            throw failure;
        }
    }

    void submitSendBlocking(RoutingId target, List<Message> parts) {
        MemorySegment handle = core.submitHandle();
        SubmitAttempt attempt = submitPartsAttempt(handle, target, parts,
            SendFlags.NONE.value(), 0, MemorySegment.NULL, false, false, 0L);
        requireSuccess(attempt);
        closeParts(parts);
    }

    RequestSubmission submitRequest(RoutingId target, List<Message> parts,
                                    Duration timeout) {
        MemorySegment handle = core.submitHandle();
        ensurePublicOwner();
        int timeoutMs = timeoutMillis(timeout);
        Pending<List<Message>> state = register(PendingKind.REQUEST, target,
            timeoutMs);
        try {
            SubmitAttempt attempt = submitPartsAttempt(handle, target, parts,
                SendFlags.DONT_WAIT.value(), timeoutMs, state.context(), true, true, 0L);
            if (attempt.result() == SubmitResult.OK) {
                if (attempt.completionId() == 0L)
                    throw new ZlinkSubmitException(SubmitResult.INTERNAL_ERROR);
                closeParts(parts);
                state.publish(Phase.REPLY, attempt.completionId(), false);
            } else if (isWritableWait(attempt)) {
                state.stage(parts, attempt.completionId());
            } else {
                throw submitFailure(attempt);
            }
            return new RequestSubmissionValue(attempt.result(), state.admitted, state.future);
        } catch (RuntimeException | Error failure) {
            state.finish(null, failure, false);
            throw failure;
        }
    }

    List<Message> submitRequestBlocking(RoutingId target,
                                        List<Message> parts,
                                        Duration timeout) {
        MemorySegment handle = core.submitHandle();
        try {
            CompletionStrand active = CompletionStrand.ACTIVE.get();
            boolean crossStrand = active != null && active != strand;
            Pending<List<Message>> state = submitRequestWithFlags(handle, target, parts,
                timeout, SendFlags.NONE.value());
            drainInline(state, crossStrand);
            return state.future.join();
        } catch (java.util.concurrent.CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw failure;
        }
    }

    private Pending<List<Message>> submitRequestWithFlags(
            MemorySegment handle, RoutingId target, List<Message> parts,
            Duration timeout, int flags) {
        Pending<List<Message>> state = null;
        try {
            state = register(PendingKind.REQUEST, null, 0);
            SubmitAttempt attempt;
            attempt = submitPartsAttempt(handle, target, parts,
                flags, timeoutMillis(timeout), state.context(), true,
                true, 0L);
            requireSuccess(attempt);
            closeParts(parts);
            if (attempt.completionId() == 0L) {
                throw new ZlinkSubmitException(
                    SubmitResult.INTERNAL_ERROR);
            }
            state.publish(Phase.REPLY, attempt.completionId(), false);
        } catch (RuntimeException | Error failure) {
            if (state != null)
                state.finish(null, failure, false);
            throw failure;
        }
        return state;
    }

    void submitReply(RoutingId target, long token, List<Message> parts) {
        MemorySegment handle = core.submitHandle();
        SubmitAttempt attempt = submitPartsAttempt(handle, target, null, null,
            parts, SendFlags.NONE.value(), 0, MemorySegment.NULL, false, false,
            token);
        requireSuccess(attempt);
        closeParts(parts);
    }

    void submitReplyBytes(byte[] targetBytes, long token, List<Message> parts) {
        Objects.requireNonNull(targetBytes, "value");
        MemorySegment handle = core.submitHandle();
        SubmitAttempt attempt = submitPartsAttempt(handle, null, targetBytes,
            null, parts, SendFlags.NONE.value(), 0, MemorySegment.NULL, false,
            false, token);
        requireSuccess(attempt);
        closeParts(parts);
    }

    void submitReplyBytes(byte[] targetBytes, long token, Message part) {
        Objects.requireNonNull(targetBytes, "value");
        Objects.requireNonNull(part, "part");
        MemorySegment handle = core.submitHandle();
        SubmitAttempt attempt = submitPartsAttempt(handle, null, targetBytes,
            part, null, SendFlags.NONE.value(), 0, MemorySegment.NULL, false,
            false, token);
        requireSuccess(attempt);
        part.close();
    }

    private static void validateRoutingIdBytes(byte[] targetBytes) {
        Objects.requireNonNull(targetBytes, "value");
        if (targetBytes.length > RoutingId.MAX_LENGTH) {
            throw new IllegalArgumentException(
                "routing id too long: " + targetBytes.length + " > "
                    + RoutingId.MAX_LENGTH);
        }
    }

    /**
     * Submits a caller-owned DONT_WAIT send. A WRITABLE token needs no
     * continuation: Core ends it and the drain closes the unmatched record.
     */
    NoWaitAttempt trackNoWaitSend(NoWaitSubmitter submitter) {
        Objects.requireNonNull(submitter, "submitter");
        core.ensureOpenForSubmit();
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment idOut = arena.allocate(ValueLayout.JAVA_LONG);
            int result = submitter.submit(MemorySegment.NULL, idOut);
            int errno = result == SubmitResult.OK.value()
                ? 0 : Native.errno();
            SubmitResult submitted = SubmitResult.fromValue(result);
            if (submitted == SubmitResult.OK
                    && idOut.get(ValueLayout.JAVA_LONG, 0) != 0L) {
                throw new ZlinkSubmitException(
                    SubmitResult.INTERNAL_ERROR);
            }
            return new NoWaitAttempt(submitted.value(), errno);
        }
    }

    private SubmitAttempt submitPartsAttempt(
            MemorySegment handle, RoutingId target, List<Message> originals, int flags,
            int timeoutMs, MemorySegment userContext, boolean completion,
            boolean request, long replyToken) {
        return submitPartsAttempt(handle, target, null, null, originals, flags,
            timeoutMs, userContext, completion, request, replyToken);
    }

    private SubmitAttempt submitPartsAttempt(
            MemorySegment handle, RoutingId target, byte[] targetBytes,
            Message singlePart, List<Message> originals, int flags,
            int timeoutMs, MemorySegment userContext, boolean completion,
            boolean request, long replyToken) {
        int partCount;
        if (singlePart != null) {
            partCount = 1;
        } else {
            validateParts(originals);
            partCount = originals.size();
        }
        NativeScratch scratch = NATIVE_SCRATCH.get();
        MemorySegment nativeTarget;
        if (target != null) {
            nativeTarget = scratch.target;
            NativeRoutingIds.write(nativeTarget, target);
        } else if (targetBytes != null) {
            validateRoutingIdBytes(targetBytes);
            nativeTarget = scratch.target;
            NativeRoutingIds.writeBytes(nativeTarget, targetBytes);
        } else {
            nativeTarget = MemorySegment.NULL;
        }
        MemorySegment idOut = completion ? scratch.id : MemorySegment.NULL;
        if (completion) {
            idOut.set(ValueLayout.JAVA_LONG, 0, 0L);
        }
        long partSize = NativeLayouts.MESSAGE_LAYOUT.byteSize();
        // Stage native headers together. zlink_msg_copy shares large
        // payload storage by refcount and avoids a Message/Arena pair per
        // part; Core consumes each staged header when it is submitted.
        MemorySegment nativeParts = scratch.parts(partCount);
        int initialized = 0;
        boolean submitted = false;
        try {
            if (singlePart != null) {
                InternalAccess.messageCopyTo(singlePart,
                    nativeParts.asSlice(0, partSize));
                initialized = 1;
            } else {
                for (; initialized < partCount; initialized++) {
                    InternalAccess.messageCopyTo(originals.get(initialized),
                        nativeParts.asSlice(partSize * initialized, partSize));
                }
            }
            submitted = true;
            int rc;
            if (!request && replyToken == 0L) {
                rc = nativeTarget.equals(MemorySegment.NULL)
                    ? Native.send(handle, nativeParts,
                        partCount, flags, userContext, idOut)
                    : Native.sendRid(handle, nativeTarget,
                        nativeParts, partCount, flags, userContext,
                        idOut);
            } else if (request) {
                rc = Native.request(handle, nativeTarget,
                    nativeParts, partCount, flags, timeoutMs,
                    userContext, idOut);
            } else {
                rc = Native.reply(handle, nativeTarget,
                    replyToken, nativeParts, partCount);
            }
            if (rc != SubmitResult.OK.value()) {
                int errno = Native.errno();
                long id = completion
                    ? idOut.get(ValueLayout.JAVA_LONG, 0) : 0L;
                return classifyFailure(SubmitResult.fromValue(rc), errno, id);
            }
            long id = completion
                ? idOut.get(ValueLayout.JAVA_LONG, 0) : 0L;
            return id == 0 ? IMMEDIATE_OK : new SubmitAttempt(SubmitResult.OK, 0, id);
        } finally {
            if (!submitted && initialized != 0) {
                NativeMessage.multipartClose(nativeParts, initialized);
            }
        }
    }

    private static void validateParts(List<Message> parts) {
        Objects.requireNonNull(parts, "parts");
        if (parts.isEmpty()) {
            throw new IllegalArgumentException("at least one message required");
        }
        for (int i = 0; i < parts.size(); i++) {
            if (parts.get(i) == null) {
                throw new NullPointerException("parts[" + i + "]");
            }
        }
    }

    private static List<Message> retainParts(List<Message> originals) {
        validateParts(originals);
        List<Message> retained = new ArrayList<>(originals.size());
        try {
            for (Message original : originals) {
                retained.add(InternalAccess.messageSharedCopyOf(original));
            }
            return retained;
        } catch (RuntimeException | Error failure) {
            try {
                closeParts(retained);
            } catch (RuntimeException closeFailure) {
                if (closeFailure != failure) failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private static void closeParts(List<Message> parts) {
        Message.closeAll(parts);
    }

    private <T> Pending<T> register(PendingKind kind, RoutingId target,
                                    int timeoutMs) {
        core.ensureOpenForSubmit();
        if (consumer.get() == ENDED)
            throw closedSubmit();
        Pending<T> entry = new Pending<>(kind, target, timeoutMs);
        pending.add(entry);
        if (core.isClosed() || consumer.get() == ENDED) {
            var failure = closedSubmit();
            entry.finish(null, failure, false);
            throw failure;
        }
        return entry;
    }

    private static ZlinkSubmitException closedSubmit() {
        return new ZlinkSubmitException(SubmitResult.TERMINATED, NativeErrno.ESHUTDOWN);
    }

    // Test-only hooks for deterministic interleaving and allocation failure
    // probes. In production only NONE is loaded so the JIT eliminates calls.
    interface RegistryHook {
        RegistryHook NONE = new RegistryHook() {};

        default void beforePopFreeCas() {}
        default void afterPopFreeEmpty() {}
        default void beforeSegmentAllocate(int segment) {}
    }

    static final class Registry {
        // Supported platforms are 64-bit only (doc/building/platforms.ko.md).
        // - Context key: (generation << 24) | index  (generation in [1, 2^40 - 1], never 0)
        // - Free head:   (tag << 24) | (index + 1)   (low 24 bits == 0 means empty)
        // Segments 0..17 hold 64 << s slots each, totaling (64 << 18) - 64 = 16,777,152
        // slots, so every valid (index + 1) fits in 24 bits with 0 reserved for empty.
        static final int INDEX_BITS = 24;
        static final int GENERATION_BITS = 64 - INDEX_BITS;
        static final int TAG_BITS = 64 - INDEX_BITS;
        static final long INDEX_MASK = (1L << INDEX_BITS) - 1L;
        static final long GENERATION_MASK = (1L << GENERATION_BITS) - 1L;
        static final long TAG_STEP = 1L << INDEX_BITS;
        static final int FIRST_SEGMENT = 64;
        static final int MAX_SEGMENT_COUNT = 18;
        private static final int FIRST_SEGMENT_LEADING_ZEROS =
            Long.numberOfLeadingZeros(FIRST_SEGMENT);
        private static final VarHandle SLOT_NEXT_FREE;
        private static final VarHandle SLOT_ENTRY;

        static {
            if (ValueLayout.ADDRESS.byteSize() != Long.BYTES) {
                throw new ExceptionInInitializerError(
                    "zlink Java binding requires a 64-bit platform (doc/building/platforms.ko.md)");
            }
            if (slotLimitFor(MAX_SEGMENT_COUNT) > INDEX_MASK) {
                throw new ExceptionInInitializerError(
                    "all slot indices + 1 must fit in INDEX_BITS with 0 reserved for empty");
            }
            try {
                MethodHandles.Lookup lookup = MethodHandles.lookup();
                SLOT_NEXT_FREE = lookup.findVarHandle(Slot.class, "nextFree", int.class);
                SLOT_ENTRY = lookup.findVarHandle(Slot.class, "entry", Pending.class);
            } catch (ReflectiveOperationException failure) {
                throw new ExceptionInInitializerError(failure);
            }
        }

        // A slot stays in its segment for the lifetime of the owner so
        // non-blocking readers can load nextFree or entry without invalidation.
        static final class Slot {
            final int index;
            int nextFree;
            long generation;
            volatile Pending<?> entry;

            Slot(int index) {
                this.index = index;
            }
        }

        private final int segmentCount;
        private final int slotLimit;
        private final AtomicReferenceArray<Slot[]> segments =
            new AtomicReferenceArray<>(MAX_SEGMENT_COUNT);
        private final AtomicInteger allocated = new AtomicInteger();
        private final AtomicLong free = new AtomicLong();
        RegistryHook hook = RegistryHook.NONE;

        Registry() {
            this(MAX_SEGMENT_COUNT);
        }

        Registry(int maxSegments) {
            this.segmentCount = maxSegments <= 0
                ? 1
                : Math.min(maxSegments, MAX_SEGMENT_COUNT);
            this.slotLimit = slotLimitFor(this.segmentCount);
        }

        static int slotLimitFor(int segments) {
            return (FIRST_SEGMENT << segments) - FIRST_SEGMENT;
        }

        static int segmentOfIndex(int index) {
            long position = Integer.toUnsignedLong(index) + FIRST_SEGMENT;
            return FIRST_SEGMENT_LEADING_ZEROS - Long.numberOfLeadingZeros(position);
        }

        static long nextGeneration(long current) {
            long next = (current + 1L) & GENERATION_MASK;
            return next != 0L ? next : 1L;
        }

        static long encodeKey(long generation, int index) {
            return (generation << INDEX_BITS) | Integer.toUnsignedLong(index);
        }

        static int decodeKey(long key, int slotLimit) {
            if ((key >>> INDEX_BITS) == 0L)
                return -1;
            int index = (int) (key & INDEX_MASK);
            return index < slotLimit ? index : -1;
        }

        int slotLimit() {
            return slotLimit;
        }

        int allocatedCount() {
            return allocated.get();
        }

        void advanceFreeTagForTest(long delta) {
            long head = free.get();
            while (true) {
                long next = ((head & ~INDEX_MASK) + (delta << INDEX_BITS)) | (head & INDEX_MASK);
                long witnessed = free.compareAndExchange(head, next);
                if (witnessed == head)
                    return;
                head = witnessed;
            }
        }

        private Slot slotAt(int index) {
            if (index < 0 || index >= slotLimit)
                return null;
            int seg = segmentOfIndex(index);
            Slot[] base = segments.getAcquire(seg);
            if (base == null)
                return null;
            int segStart = (FIRST_SEGMENT << seg) - FIRST_SEGMENT;
            return base[index - segStart];
        }

        private void ensureSegment(int seg) {
            if (segments.getAcquire(seg) != null)
                return;
            hook.beforeSegmentAllocate(seg);
            int size = FIRST_SEGMENT << seg;
            int baseIndex = size - FIRST_SEGMENT;
            Slot[] fresh = new Slot[size];
            for (int i = 0; i < size; i++)
                fresh[i] = new Slot(baseIndex + i);
            segments.compareAndSet(seg, null, fresh);
        }

        private Slot tryPopFree() {
            long head = free.get();
            while (true) {
                int encoded = (int) (head & INDEX_MASK);
                if (encoded == 0)
                    return null;
                Slot top = slotAt(encoded - 1);
                int nextEncoded = (int) SLOT_NEXT_FREE.getOpaque(top);
                long nextHead = ((head & ~INDEX_MASK) + TAG_STEP)
                    | Integer.toUnsignedLong(nextEncoded);
                hook.beforePopFreeCas();
                long witnessed = free.compareAndExchange(head, nextHead);
                if (witnessed == head)
                    return top;
                head = witnessed;
            }
        }

        private void pushFree(Slot slot) {
            long head = free.get();
            while (true) {
                SLOT_NEXT_FREE.setOpaque(slot, (int) (head & INDEX_MASK));
                long nextHead = ((head & ~INDEX_MASK) + TAG_STEP)
                    | Integer.toUnsignedLong(slot.index + 1);
                long witnessed = free.compareAndExchange(head, nextHead);
                if (witnessed == head)
                    return;
                head = witnessed;
            }
        }

        private Slot reserve() {
            while (true) {
                Slot slot = tryPopFree();
                if (slot != null)
                    return slot;
                hook.afterPopFreeEmpty();
                int index = allocated.get();
                if (index >= slotLimit) {
                    slot = tryPopFree();
                    if (slot != null)
                        return slot;
                    throw new ZlinkSubmitException(SubmitResult.OUT_OF_MEMORY, NativeErrno.ENOMEM);
                }
                ensureSegment(segmentOfIndex(index));
                if (allocated.compareAndSet(index, index + 1))
                    return slotAt(index);
            }
        }

        void add(Pending<?> entry) {
            Slot slot = reserve();
            long generation = nextGeneration(slot.generation);
            slot.generation = generation;
            entry.token = encodeKey(generation, slot.index);
            entry.slot = slot;
            SLOT_ENTRY.setVolatile(slot, entry);
        }

        Pending<?> find(long token) {
            int index = decodeKey(token, slotLimit);
            if (index < 0)
                return null;
            Slot slot = slotAt(index);
            if (slot == null)
                return null;
            Pending<?> entry = (Pending<?>) SLOT_ENTRY.getAcquire(slot);
            return entry != null && entry.token == token ? entry : null;
        }

        void remove(Pending<?> entry) {
            Slot slot = entry.slot;
            if (slot == null || !SLOT_ENTRY.compareAndSet(slot, entry, null))
                return; // Shutdown detached the entry.
            pushFree(slot);
        }

        void seal() {
            // ENDED is set before this sweep. A registration missed here
            // observes ENDED in register() after publishing its entry.
            int remaining = allocated.get();
            for (int seg = 0; remaining > 0 && seg < segmentCount; seg++) {
                int length = Math.min(remaining, FIRST_SEGMENT << seg);
                Slot[] base = segments.get(seg);
                if (base != null) {
                    for (int i = 0; i < length; i++) {
                        Pending<?> entry = (Pending<?>) SLOT_ENTRY.getAndSet(base[i], null);
                        if (entry != null)
                            entry.terminate();
                    }
                }
                remaining -= length;
            }
        }
    }

    int drain() {
        int role;
        do {
            role = consumer.get();
            if (role < REGISTERED || (role & DRAINING) != 0)
                return 0;
        } while (!consumer.compareAndSet(role, role | DRAINING));
        try {
            return drainAvailable();
        } finally {
            if (consumer.updateAndGet(value -> value & ~DRAINING) == 0)
                wakeWaiters();
        }
    }

    // Only blocking callers and a registration racing an inline receive
    // need a waiter. Recheck after linking to cover an earlier handoff.
    private void awaitChange(java.util.function.BooleanSupplier waiting) {
        Thread thread = Thread.currentThread();
        observer.beforeWaiterLink();
        waiters.add(thread);
        if (waiting.getAsBoolean()) {
            observer.beforePark();
            LockSupport.park(this);
        }
        waiters.remove(thread);
    }

    private void wakeWaiters() {
        if (!waiters.isEmpty()) {
            for (Thread thread : waiters.toArray(Thread[]::new))
                LockSupport.unpark(thread);
        }
    }

    private void drainInline(Pending<List<Message>> target, boolean crossStrand) {
        boolean interrupted = false;
        try {
            while (!target.future.isDone()) {
                if (consumer.get() == ENDED)
                    return;
                if (consumer.get() != 0 || (!crossStrand && !strand.available())) {
                    interrupted |= Thread.interrupted();
                    awaitChange(() -> !target.future.isDone() && consumer.get() != ENDED
                        && (consumer.get() != 0 || (!crossStrand && !strand.available())));
                    continue;
                }
                // Cross-strand calls have a private reply. Neither runner
                // may wait for the other to finish its user continuation.
                boolean acquired = !crossStrand && strand.enterInline();
                if (!crossStrand && !acquired && !strand.isCurrent())
                    continue;
                try {
                    if (!consumer.compareAndSet(0, INLINE))
                        continue;
                    try {
                        if (!target.future.isDone() && (crossStrand || !strand.hasQueued())) {
                            receiveOneBlocking();
                            drainAvailable();
                        }
                    } catch (RuntimeException | Error failure) {
                        target.finish(null, failure, true);
                        throw failure;
                    } finally {
                        consumer.compareAndSet(INLINE, 0);
                        wakeWaiters();
                    }
                } finally {
                    if (!crossStrand)
                        strand.completeQueued(acquired);
                }
            }
        } finally {
            if (interrupted)
                Thread.currentThread().interrupt();
        }
    }

    private void receiveOneBlocking() {
        if (core.isClosed() || consumer.get() == ENDED)
            throw closedSubmit();
        MemorySegment handle = socket.handle();
        MemorySegment completion = NATIVE_SCRATCH.get().completion;
        while (true) {
            int rc = Native.completionRecv(handle, completion, 0);
            if (rc == RecvResult.NO_DATA.value())
                continue;
            if (rc != RecvResult.OK.value()) {
                throw new ZlinkRecvException(RecvResult.fromValue(rc),
                    Native.errno());
            }
            capture(completion);
            return;
        }
    }

    private int drainAvailable() {
        int progress = 0;
        MemorySegment handle = socket.handle();
        MemorySegment completion = NATIVE_SCRATCH.get().completion;
        while (!core.isClosed() && consumer.get() != ENDED) {
            int rc = Native.completionRecv(handle, completion,
                RECV_DONT_WAIT);
            if (rc == RecvResult.NO_DATA.value()) {
                Pending<?> state;
                while (!core.isClosed() && consumer.get() != ENDED && (state = retries.poll()) != null) {
                    state.retry();
                }
                break;
            }
            if (rc == RecvResult.BUSY.value()) {
                break;
            }
            if (rc != RecvResult.OK.value()) {
                throw new ZlinkRecvException(RecvResult.fromValue(rc),
                    Native.errno());
            }
            capture(completion);
            progress++;
        }
        return progress;
    }

    private void capture(MemorySegment completion) {
        Pending<?> entry;
        Object result = null;
        try {
            long token = completion.get(ValueLayout.ADDRESS,
                NativeLayouts.COMPLETION_CONTEXT_OFFSET).address();
            entry = pending.find(token);
            if (entry != null) {
                AttemptState current = entry.awaitPublication();
                if (current.phase != Phase.DONE) {
                    try {
                        result = current.phase == Phase.REPLY
                            ? readReply(completion, current.id)
                            : readWritable(completion);
                    } catch (RuntimeException failure) {
                        result = failure;
                    }
                }
            }
        } finally {
            Native.completionClose(completion);
            observer.recordClosed();
        }
        if (result != null)
            entry.capture(result);
    }

    private List<Message> readReply(MemorySegment completion, long expectedId) {
        if (completion.get(ValueLayout.JAVA_INT, NativeLayouts.COMPLETION_KIND_OFFSET)
                != CompletionKind.REQUEST.value()
            || completion.get(ValueLayout.JAVA_LONG, NativeLayouts.COMPLETION_ID_OFFSET)
                != expectedId) {
            throw new ZlinkRequestException(RequestResult.PROTOCOL_ERROR);
        }
        RequestResult result = RequestResult.fromValue(completion.get(
            ValueLayout.JAVA_INT, NativeLayouts.COMPLETION_REQUEST_RESULT_OFFSET));
        if (result != RequestResult.OK) {
            throw new ZlinkRequestException(result);
        }
        MemorySegment parts = completion.get(ValueLayout.ADDRESS,
            NativeLayouts.COMPLETION_REPLY_PARTS_OFFSET);
        long count = completion.get(ValueLayout.JAVA_LONG,
            NativeLayouts.COMPLETION_REPLY_COUNT_OFFSET);
        List<Message> adopted = List.of(
            InternalAccess.messageFromOwnedMessageVectorShared(parts, count));
        observer.afterAdoption(adopted);
        return adopted;
    }

    private WritableCompletion readWritable(MemorySegment completion) {
        return new WritableCompletion(
            completion.get(ValueLayout.JAVA_INT, NativeLayouts.COMPLETION_KIND_OFFSET),
            completion.get(ValueLayout.JAVA_LONG,
                NativeLayouts.COMPLETION_ID_OFFSET),
            completion.get(ValueLayout.ADDRESS,
                NativeLayouts.COMPLETION_CONTEXT_OFFSET).address(),
            completion.get(ValueLayout.JAVA_INT,
                NativeLayouts.COMPLETION_SEND_RESULT_OFFSET),
            completion.get(ValueLayout.JAVA_INT,
                NativeLayouts.COMPLETION_SEND_ERRNO_OFFSET));
    }

    private boolean hasPublicOwner() {
        return consumer.get() >= REGISTERED;
    }

    private void ensurePublicOwner() {
        if (!hasPublicOwner()) {
            if (consumer.get() == ENDED || core.isClosed())
                throw closedSubmit();
            throw new ZlinkSubmitException(SubmitResult.INVALID_STATE);
        }
    }

    void transferToPublic() {
        boolean interrupted = false;
        try {
            while (true) {
                int role = consumer.get();
                if (role == ENDED)
                    return;
                if (role == INLINE) {
                    interrupted |= Thread.interrupted();
                    awaitChange(() -> consumer.get() == INLINE);
                } else if (consumer.compareAndSet(role, role + REGISTERED)) {
                    return;
                }
            }
        } finally {
            if (interrupted)
                Thread.currentThread().interrupt();
        }
    }

    void releasePublic() {
        if (consumer.updateAndGet(role -> role == ENDED ? ENDED : role - REGISTERED) == 0)
            wakeWaiters();
    }

    void shutdown() {
        if (consumer.getAndSet(ENDED) != ENDED) {
            pending.seal();
            wakeWaiters();
        }
    }

    @Override
    public void close() {
        shutdown();
        strand.close();
    }

    private static SubmitAttempt classifyFailure(SubmitResult result, int errno,
                                                 long id) {
        SubmitAttempt attempt = new SubmitAttempt(result, errno, id);
        if (isWritableWait(attempt) && errno != NativeErrno.EAGAIN) {
            return new SubmitAttempt(SubmitResult.INTERNAL_ERROR, NativeErrno.EPROTO, 0L);
        }
        return attempt;
    }

    private static boolean isWritableWait(SubmitAttempt attempt) {
        return attempt.result() == SubmitResult.BACKPRESSURED
            && attempt.completionId() != 0L;
    }

    private static void requireSuccess(SubmitAttempt attempt) {
        if (attempt.result() != SubmitResult.OK) {
            throw submitFailure(attempt);
        }
    }

    private static ZlinkSubmitException submitFailure(
            SubmitAttempt attempt) {
        return new ZlinkSubmitException(attempt.result(), attempt.errno());
    }

    private static ZlinkSubmitException writableFailure(int result, int errno) {
        return new ZlinkSubmitException(
            result == SEND_NOT_FOUND ? SubmitResult.NOT_FOUND
                : SubmitResult.NOT_CONNECTED, errno);
    }

    private static int timeoutMillis(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.toMillis() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("timeout is out of range");
        }
        return (int) timeout.toMillis();
    }

    private enum PendingKind {
        REQUEST,
        RETRY_SEND
    }

    private record SubmitAttempt(SubmitResult result, int errno,
                                 long completionId) {
    }

    record NoWaitAttempt(int result, int errno) {
    }

    @FunctionalInterface
    interface NoWaitSubmitter {
        int submit(MemorySegment userContext,
                   MemorySegment completionIdOut);
    }

    private record WritableCompletion(int kind, long completionId,
                                      long context,
                                      int sendResult, int terminalErrno) {
    }

    private record SendSubmissionValue(
            SubmitResult result,
            CompletionStage<Void> admission) implements SendSubmission {
        @Override
        public CompletionStage<Void> admitted() {
            return admission instanceof Stage<Void> stage ? stage.expose() : admission;
        }
    }

    private record RequestSubmissionValue(
            SubmitResult result,
            Stage<Void> admission, Stage<List<Message>> response)
            implements RequestSubmission {
        @Override
        public CompletionStage<Void> admitted() {
            return admission == null ? COMPLETED_ADMISSION : admission.expose();
        }

        @Override
        public CompletionStage<List<Message>> reply() {
            return response.expose();
        }
    }

    private final class CompletionStrand implements Executor {
        private static final ThreadLocal<CompletionStrand> ACTIVE = new ThreadLocal<>();
        private final ConcurrentLinkedQueue<Runnable> queue = new ConcurrentLinkedQueue<>();
        private final AtomicReference<Object> runner = new AtomicReference<>();

        @Override
        public void execute(Runnable action) {
            queue.add(action);
            schedule();
        }

        private void schedule() {
            if (runner.get() != null)
                return;
            Submission ticket = new Submission();
            if (!runner.compareAndSet(null, ticket))
                return;
            try {
                CompletionWorkers.execute(ticket);
            } catch (RuntimeException | Error failure) {
                // A failed submission must not reserve this strand forever.
                if (runner.compareAndSet(ticket, null))
                    wakeWaiters();
                throw failure;
            }
        }

        boolean hasQueued() {
            return !queue.isEmpty();
        }

        boolean isCurrent() {
            return runner.get() == Thread.currentThread();
        }

        boolean available() {
            Object current = runner.get();
            return current == null || current == Thread.currentThread();
        }

        boolean enterInline() {
            return runner.compareAndSet(null, Thread.currentThread());
        }

        void close() {
            if (isCurrent())
                completeQueued(false);
        }

        void completeQueued(boolean release) {
            CompletionStrand previous = ACTIVE.get();
            ACTIVE.set(this);
            try {
                Runnable task;
                while ((task = queue.poll()) != null)
                    task.run();
            } finally {
                if (previous == null)
                    ACTIVE.remove();
                else
                    ACTIVE.set(previous);
                if (release) {
                    runner.set(null);
                    if (!queue.isEmpty())
                        schedule();
                    wakeWaiters();
                }
            }
        }

        private final class Submission implements Runnable {
            @Override
            public void run() {
                try {
                    if (runner.compareAndSet(this, Thread.currentThread()))
                        completeQueued(true);
                } catch (Throwable failure) {
                    Thread thread = Thread.currentThread();
                    Thread.UncaughtExceptionHandler handler = thread.getUncaughtExceptionHandler();
                    if (handler != null) {
                        try {
                            handler.uncaughtException(thread, failure);
                        } catch (Throwable ignored) {
                            // A failing handler must not terminate the worker.
                        }
                    }
                }
            }
        }
    }

    private enum Phase { CALL, PUBLISHING, WRITABLE, READY, REPLY, DONE }
    private static final int CANCEL_ADMISSION = 1;
    private static final int CANCEL_REPLY = 2;
    private static final int CANCEL_ALL = CANCEL_ADMISSION | CANCEL_REPLY;
    private static final int CLOSING = 4;

    // Identity distinguishes successive attempts even when a token repeats.
    private record AttemptState(Phase phase, long id, int claims) {
        boolean closing() {
            return (claims & CLOSING) != 0;
        }

        boolean cancelled() {
            return (claims & CANCEL_ALL) != 0;
        }

        // The only judge of a late cancellation: the state fixes an outcome
        // before the stage ends. PUBLISHING means that Core accepted the request.
        boolean fixed(int stage) {
            return phase == Phase.DONE || closing()
                || phase == Phase.PUBLISHING && stage == CANCEL_ADMISSION;
        }

        AttemptState claim(int bit) {
            return new AttemptState(phase, id, claims | bit);
        }
    }

    private static final AttemptState FIRST = new AttemptState(Phase.CALL, 0, 0);
    private static final AttemptState DONE = new AttemptState(Phase.DONE, 0, 0);
    private static final AttemptState CANCELLED = new AttemptState(Phase.DONE, 0, CANCEL_ALL);
    private static final VarHandle STATE;
    private static final VarHandle VIEW;
    private static final VarHandle JOINERS;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            VIEW = lookup.findVarHandle(Stage.class, "view", CompletableFuture.class);
            STATE = lookup.findVarHandle(Pending.class, "state", AttemptState.class);
            JOINERS = lookup.findVarHandle(Pending.class, "joiners", WaiterNode.class);
        } catch (ReflectiveOperationException failure) {
            throw new ExceptionInInitializerError(failure);
        }
    }

    private static final class WaiterNode {
        final Thread thread;
        WaiterNode next;
        volatile boolean drained;

        WaiterNode(Thread thread) {
            this.thread = thread;
        }
    }

    private static final class Stage<V> extends CompletableFuture<V> {
        private volatile CompletableFuture<V> view;
        private volatile Pending<?> entry;
        private final int bit;

        Stage(Pending<?> entry, int bit) {
            this.entry = entry;
            this.bit = bit;
        }

        // Only expose the actual terminal when it can no longer fire a
        // previously registered dependent on the thread publishing the result.
        CompletableFuture<V> expose() {
            CompletableFuture<V> exposed = view;
            if (exposed != null)
                return exposed;
            Pending<?> pending = entry;
            var candidate = pending == null || isDone() ? null : new CompletionFuture<>(this);
            CompletableFuture<V> selected = candidate == null ? this : candidate;
            @SuppressWarnings("unchecked")
            var previous = (CompletableFuture<V>) VIEW.compareAndExchange(this, null, selected);
            if (previous != null)
                return previous;
            if (candidate != null)
                whenCompleteAsync(candidate::notifyDependents, pending.strand());
            return selected;
        }

        @Override
        public boolean cancel(boolean interrupt) {
            Pending<?> pending = entry;
            if (pending == null || isDone())
                return super.cancel(interrupt);
            while (true) {
                AttemptState current = pending.state;
                if (current.fixed(bit))
                    return current == CANCELLED ? super.cancel(interrupt) : isCancelled();
                if (current.phase == Phase.WRITABLE || current.phase == Phase.READY) {
                    if (pending.withdraw(current, false))
                        return isCancelled();
                    continue;
                }
                if (STATE.compareAndSet(pending, current, current.claim(bit))) {
                    // Native failure takes precedence over in-flight cancellation.
                    return current.phase == Phase.CALL || super.cancel(interrupt);
                }
            }
        }

        boolean settle(V value, Throwable failure, int claims) {
            if ((claims & bit) != 0) {
                super.cancel(false);
                return false;
            }
            return failure == null ? complete(value) : completeExceptionally(failure);
        }
    }

    private final class Pending<T> {
        private Registry.Slot slot;
        private long token; // Assigned before registry publication.
        private final RoutingId target;
        private final int requestTimeoutMs;
        private volatile AttemptState state = FIRST;
        private volatile WaiterNode joiners;
        private List<Message> retained = List.of();
        private final Stage<T> future;
        private Stage<Void> admitted;

        Pending(PendingKind kind, RoutingId target, int requestTimeoutMs) {
            this.target = target;
            this.requestTimeoutMs = requestTimeoutMs;
            future = kind == PendingKind.REQUEST ? new Stage<>(this, CANCEL_REPLY) : null;
        }

        CompletionStrand strand() {
            return strand;
        }

        MemorySegment context() {
            return MemorySegment.ofAddress(token);
        }

        void stage(List<Message> parts, long id) {
            admitted = new Stage<>(this, CANCEL_ADMISSION);
            retained = retainParts(parts);
            closeParts(parts);
            publish(Phase.WRITABLE, id, false);
        }

        private void releaseRetained() {
            List<Message> parts = retained;
            retained = List.of();
            closeParts(parts);
        }

        // The publisher owns staging through the call. PUBLISHING orders an
        // accepted admission ahead of any reply, cancellation or close outcome.
        void publish(Phase phase, long id, boolean retry) {
            AttemptState current;
            if (retry && phase == Phase.REPLY) {
                AttemptState publishing;
                do {
                    current = state;
                    publishing = new AttemptState(Phase.PUBLISHING, id, current.claims);
                } while (!STATE.compareAndSet(this, current, publishing));
                releaseRetained();
                observer.beforeHandoff();
                admitted.settle(null, null, 0);
                // The application may also have ended admission without cancelling it.
                if (admitted.isCancelled() || publishing.cancelled())
                    future.settle(null, null, CANCEL_REPLY);
            }
            do {
                current = state;
                // Closing rejects later claims, so a recorded cancellation came first.
                if (phase == Phase.WRITABLE && current.cancelled()) {
                    if (withdraw(current, retry))
                        return;
                    continue;
                }
                if (current.closing()) {
                    finish(null, terminated(), retry);
                    return;
                }
                if (STATE.compareAndSet(this, current, new AttemptState(phase, id, current.claims)))
                    break;
            } while (true);
            signalPublication();
        }

        AttemptState awaitPublication() {
            AttemptState current = state;
            if (current.phase != Phase.CALL && current.phase != Phase.PUBLISHING)
                return current;
            boolean interrupted = false;
            WaiterNode node = null;
            try {
                while (true) {
                    if (node == null || node.drained) {
                        node = new WaiterNode(Thread.currentThread());
                        while (true) {
                            WaiterNode head = joiners;
                            node.next = head;
                            if (JOINERS.compareAndSet(this, head, node))
                                break;
                        }
                    }
                    current = state;
                    if (current.phase != Phase.CALL && current.phase != Phase.PUBLISHING)
                        return current;
                    LockSupport.park(this);
                    interrupted |= Thread.interrupted();
                }
            } finally {
                if (interrupted)
                    Thread.currentThread().interrupt();
            }
        }

        private void signalPublication() {
            if (joiners == null)
                return;
            WaiterNode head = (WaiterNode) JOINERS.getAndSet(this, null);
            for (WaiterNode node = head; node != null; node = node.next) {
                node.drained = true;
                LockSupport.unpark(node.thread);
            }
        }

        void capture(Object result) {
            if (result instanceof Throwable failure) {
                finish(null, failure, true);
            } else if (result instanceof WritableCompletion writable) {
                captureWritable(writable);
            } else {
                finish(result, null, true);
            }
        }

        private void captureWritable(WritableCompletion record) {
            while (true) {
                AttemptState current = state;
                if (current.phase != Phase.WRITABLE)
                    return;
                if (record.kind == CompletionKind.WRITABLE.value()
                        && record.completionId != current.id)
                    return; // An older attempt cannot consume the armed token.
                if (record.kind != CompletionKind.WRITABLE.value() || record.context != token) {
                    finish(null, new ZlinkSubmitException(SubmitResult.INTERNAL_ERROR), true);
                } else if (record.sendResult == SEND_NOT_FOUND
                        || record.sendResult == SEND_NOT_CONNECTED) {
                    finish(null, writableFailure(record.sendResult, record.terminalErrno), true);
                } else if (record.sendResult != SEND_ADMITTED || record.terminalErrno != 0) {
                    finish(null, new ZlinkSubmitException(SubmitResult.INTERNAL_ERROR,
                        NativeErrno.EPROTO), true);
                } else if (STATE.compareAndSet(this, current,
                        new AttemptState(Phase.READY, current.id, current.claims))) {
                    retries.add(this);
                } else {
                    continue;
                }
                return;
            }
        }

        void retry() {
            AttemptState current;
            do {
                current = state;
                if (current.phase != Phase.READY)
                    return;
                if (consumer.get() == ENDED || core.isClosed()) {
                    finish(null, terminated(), true);
                    return;
                }
            } while (!STATE.compareAndSet(this, current, new AttemptState(Phase.CALL, current.id,
                current.claims)));
            try {
                boolean request = future != null;
                SubmitAttempt attempt = submitPartsAttempt(core.submitHandle(), target, retained,
                    SendFlags.DONT_WAIT.value(), requestTimeoutMs, context(), true, request, 0L);
                if (isWritableWait(attempt)) {
                    publish(Phase.WRITABLE, attempt.completionId(), true);
                } else if (attempt.result() != SubmitResult.OK) {
                    finish(null, submitFailure(attempt), true);
                } else if (request != (attempt.completionId() != 0)) {
                    finish(null, new ZlinkSubmitException(SubmitResult.INTERNAL_ERROR), true);
                } else if (request) {
                    publish(Phase.REPLY, attempt.completionId(), true);
                } else {
                    // An accepted retry wins over cancellation claimed during the call.
                    do {
                        current = state;
                    } while (!finishFrom(current, null, null, true, 0));
                }
            } catch (RuntimeException | Error failure) {
                finish(null, failure, true);
            }
        }

        private RuntimeException terminated() {
            return future != null
                ? new ZlinkRequestException(RequestResult.TERMINATED, NativeErrno.ESHUTDOWN)
                : closedSubmit();
        }

        void terminate() {
            while (true) {
                AttemptState current = state;
                if (current.phase == Phase.DONE || current.closing())
                    return;
                if (current.phase != Phase.CALL && current.phase != Phase.PUBLISHING) {
                    if (finishFrom(current, null, terminated(), false))
                        return;
                } else if (STATE.compareAndSet(this, current, current.claim(CLOSING))) {
                    return;
                }
            }
        }

        void finish(Object value, Throwable failure, boolean drain) {
            while (true) {
                AttemptState current = state;
                if (current.phase == Phase.DONE) {
                    closeCapturedValue(value);
                    return;
                }
                if (finishFrom(current, value, failure, drain))
                    return;
            }
        }

        private boolean withdraw(AttemptState current, boolean drain) {
            return finishFrom(current, null, null, drain, CANCEL_ALL);
        }

        private boolean finishFrom(AttemptState current, Object value, Throwable failure,
                                   boolean drain) {
            int cancellations = current.phase != Phase.CALL || failure == null ? current.claims : 0;
            return finishFrom(current, value, failure, drain, cancellations);
        }

        private boolean finishFrom(AttemptState current, Object value, Throwable failure,
                                   boolean drain, int cancellations) {
            if (!STATE.compareAndSet(this, current,
                    (cancellations & CANCEL_ALL) == 0 ? DONE : CANCELLED))
                return false;
            signalPublication();
            pending.remove(this);
            try {
                releaseRetained();
            } catch (RuntimeException | Error closeFailure) {
                if (failure == null) {
                    failure = closeFailure;
                    closeCapturedValue(value);
                    value = null;
                } else if (failure != closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
            if (admitted == null && future == null)
                return true;
            if (drain)
                observer.beforeHandoff();
            complete(value, failure, cancellations);
            return true;
        }

        private void complete(Object value, Throwable failure, int cancellations) {
            try {
                if (admitted != null && !admitted.isDone())
                    admitted.settle(null, failure, cancellations);
                if (future != null) {
                    @SuppressWarnings("unchecked")
                    T typed = (T) value;
                    if (!future.settle(typed, failure, cancellations))
                        closeCapturedValue(typed);
                }
            } finally {
                if (admitted != null)
                    admitted.entry = null;
                if (future != null)
                    future.entry = null;
                if (future != null && !waiters.isEmpty())
                    wakeWaiters();
            }
        }
    }

    private static void closeCapturedValue(Object value) {
        if (!(value instanceof List<?> values)) {
            return;
        }
        @SuppressWarnings("unchecked")
        List<Message> parts = (List<Message>) values;
        Message.closeAll(parts);
    }
}
