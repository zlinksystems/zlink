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
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveAction;
import java.util.concurrent.atomic.AtomicLong;

/** Socket-local owner for Core pull completions and writable send retries. */
final class CompletionOwner implements AutoCloseable {
    private static final int SEND_ADMITTED = 0;
    private static final int SEND_NOT_FOUND = 801;
    private static final int SEND_NOT_CONNECTED = 802;
    private static final int RECV_DONT_WAIT = 1;
    private static final SendSubmission COMPLETED_SEND =
        new SendSubmissionValue(SubmitResult.OK, CompletableFuture.completedStage(null));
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
    private final AtomicLong nextContext = new AtomicLong(1);
    private final Registry pending = new Registry();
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
    private PublicSettlement publicSettlementHead;
    private PublicSettlement publicSettlementTail;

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
        this.socket = Objects.requireNonNull(socket, "socket");
        this.core = Objects.requireNonNull(core, "core");
    }

    SendSubmission submitSend(RoutingId target, List<Message> parts) {
        MemorySegment handle = core.submitHandle();
        boolean hasPublicOwner = hasPublicOwner();
        Pending<Void> state = register(PendingKind.RETRY_SEND, target, 0, false);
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
            timeoutMs, false);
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
                timeout, SendFlags.NONE.value(), active != null);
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
            Duration timeout, int flags, boolean privateReply) {
        Pending<List<Message>> state = null;
        try {
            state = register(PendingKind.REQUEST, null, 0, privateReply);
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
        SubmitAttempt attempt = submitPartsAttempt(handle, target, parts,
            SendFlags.NONE.value(), 0, MemorySegment.NULL, false, false, token);
        requireSuccess(attempt);
        closeParts(parts);
    }

    /**
     * Submits a caller-owned DONT_WAIT send. A WRITABLE token needs no
     * continuation: Core ends it and the drain closes the unmatched record.
     */
    NoWaitAttempt trackNoWaitSend(NoWaitSubmitter submitter) {
        Objects.requireNonNull(submitter, "submitter");
        long token = nextContextToken();
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment idOut = arena.allocate(ValueLayout.JAVA_LONG);
            int result = submitter.submit(MemorySegment.ofAddress(token),
                idOut);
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
        validateParts(originals);
        NativeScratch scratch = NATIVE_SCRATCH.get();
        MemorySegment nativeTarget = target == null ? MemorySegment.NULL
            : scratch.target;
        if (target != null) {
            NativeRoutingIds.write(nativeTarget, target);
        }
        MemorySegment idOut = completion ? scratch.id : MemorySegment.NULL;
        if (completion) {
            idOut.set(ValueLayout.JAVA_LONG, 0, 0L);
        }
        long partSize = NativeLayouts.MESSAGE_LAYOUT.byteSize();
        // Stage native headers together. zlink_msg_copy shares large
        // payload storage by refcount and avoids a Message/Arena pair per
        // part; Core consumes each staged header when it is submitted.
        MemorySegment nativeParts = scratch.parts(originals.size());
        int initialized = 0;
        boolean submitted = false;
        try {
            for (; initialized < originals.size(); initialized++) {
                InternalAccess.messageCopyTo(originals.get(initialized),
                    nativeParts.asSlice(partSize * initialized, partSize));
            }
            submitted = true;
            int rc;
            if (!request && replyToken == 0L) {
                rc = target == null
                    ? Native.send(handle, nativeParts,
                        originals.size(), flags, userContext, idOut)
                    : Native.sendRid(handle, nativeTarget,
                        nativeParts, originals.size(), flags, userContext,
                        idOut);
            } else if (request) {
                rc = Native.request(handle, nativeTarget,
                    nativeParts, originals.size(), flags, timeoutMs,
                    userContext, idOut);
            } else {
                rc = Native.reply(handle, nativeTarget,
                    replyToken, nativeParts, originals.size());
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
            for (int index = submitted ? initialized : 0;
                 index < initialized; index++) {
                NativeMessage.messageClose(nativeParts.asSlice(
                    partSize * index, partSize));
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
                                    int timeoutMs, boolean privateReply) {
        Pending<T> entry = new Pending<>(nextContextToken(), kind, target, timeoutMs, privateReply);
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

    private long nextContextToken() {
        core.ensureOpenForSubmit();
        long token = nextContext.getAndIncrement();
        return token != 0 ? token : nextContext.getAndIncrement();
    }

    // Readers retain a stable snapshot. Only the prefix before a removed
    // identity needs copying, even when concurrent inserts change the head.
    // The last entry is its own one-element list. Only a collision needs a link.
    sealed interface Bucket {
        Pending<?> entry();
        Bucket next();
    }

    private record Link(Pending<?> entry, Bucket next) implements Bucket {}

    private static final class Registry {
        private static final Link SEALED = new Link(null, null);
        private final AtomicReferenceArray<Bucket> buckets = new AtomicReferenceArray<>(64);

        private int index(long token) {
            return (int) token & (buckets.length() - 1);
        }

        void add(Pending<?> entry) {
            int i = index(entry.token);
            Bucket head;
            do {
                head = buckets.get(i);
                if (head == SEALED)
                    throw closedSubmit();
            } while (!buckets.compareAndSet(i, head, prepend(entry, head)));
        }

        private static Bucket prepend(Pending<?> entry, Bucket next) {
            return next == null ? entry : new Link(entry, next);
        }

        Pending<?> find(long token) {
            for (Bucket p = buckets.get(index(token)); p != null && p != SEALED; p = p.next())
                if (p.entry().token == token)
                    return p.entry();
            return null;
        }

        void remove(Pending<?> entry) {
            int i = index(entry.token);
            while (true) {
                Bucket head = buckets.get(i);
                if (head == SEALED)
                    return;
                Bucket at = head;
                Bucket prefix = null;
                while (at != null && at.entry() != entry) {
                    prefix = prepend(at.entry(), prefix);
                    at = at.next();
                }
                if (at == null)
                    return;
                Bucket next = at.next();
                for (; prefix != null; prefix = prefix.next())
                    next = prepend(prefix.entry(), next);
                if (buckets.compareAndSet(i, head, next))
                    return;
            }
        }

        void seal(boolean asynchronous) {
            for (int i = 0; i < buckets.length(); i++) {
                Bucket head = buckets.getAndSet(i, SEALED);
                for (Bucket p = head; p != null && p != SEALED; p = p.next())
                    p.entry().terminate(asynchronous);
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
            try {
                handoff();
            } finally {
                if (consumer.updateAndGet(value -> value & ~DRAINING) == 0)
                    wakeWaiters();
            }
        }
    }

    private void handoff() {
        if (publicSettlementHead == null)
            return;
        observer.beforeHandoff();
        strand.post(detachPublicSettlements());
    }

    private void enqueuePublicSettlement(PublicSettlement state) {
        if (publicSettlementTail == null) {
            publicSettlementHead = state;
        } else {
            publicSettlementTail.next = state;
        }
        publicSettlementTail = state;
    }

    private PublicSettlement detachPublicSettlements() {
        PublicSettlement head = publicSettlementHead;
        publicSettlementHead = null;
        publicSettlementTail = null;
        return head;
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
                        try {
                            handoff();
                        } finally {
                            consumer.compareAndSet(INLINE, 0);
                            wakeWaiters();
                        }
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
                        result = readResult(completion, current.phase == Phase.REPLY);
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

    private Object readResult(MemorySegment completion, boolean request) {
        int kindValue = completion.get(ValueLayout.JAVA_INT,
            NativeLayouts.COMPLETION_KIND_OFFSET);
        if (request) {
            long completionId = completion.get(ValueLayout.JAVA_LONG,
                NativeLayouts.COMPLETION_ID_OFFSET);
            Object outcome;
            if (kindValue != CompletionKind.REQUEST.value()) {
                outcome = new ZlinkRequestException(
                    RequestResult.PROTOCOL_ERROR);
            } else {
                RequestResult result = RequestResult.fromValue(completion.get(
                    ValueLayout.JAVA_INT,
                    NativeLayouts.COMPLETION_REQUEST_RESULT_OFFSET));
                if (result != RequestResult.OK) {
                    outcome = new ZlinkRequestException(result);
                } else {
                    MemorySegment parts = completion.get(ValueLayout.ADDRESS,
                        NativeLayouts.COMPLETION_REPLY_PARTS_OFFSET);
                    long count = completion.get(ValueLayout.JAVA_LONG,
                        NativeLayouts.COMPLETION_REPLY_COUNT_OFFSET);
                    Message[] replies = InternalAccess
                        .messageFromOwnedMessageVectorShared(parts, count);
                    List<Message> adopted = List.of(replies);
                    observer.afterAdoption(adopted);
                    outcome = adopted;
                }
            }
            return new RequestCompletion(completionId, outcome);
        }

        return new WritableCompletion(kindValue,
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
        end(true);
    }

    @Override
    public void close() {
        end(false);
        strand.close();
    }

    private void end(boolean asynchronous) {
        if (consumer.getAndSet(ENDED) != ENDED) {
            pending.seal(asynchronous);
            wakeWaiters();
        }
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

    private record RequestCompletion(long completionId, Object outcome) {
    }

    private record SendSubmissionValue(
            SubmitResult result,
            CompletionStage<Void> admitted) implements SendSubmission {
    }

    private record RequestSubmissionValue(
            SubmitResult result,
            CompletionStage<Void> admitted,
            CompletionStage<List<Message>> reply)
            implements RequestSubmission {
    }

    // The fixture pauses the runner inside the preceding callback.
    void wrapQueuedSettlements(java.util.function.UnaryOperator<Runnable> wrap) {
        for (PublicSettlement batch : strand.queue) {
            for (PublicSettlement p = batch; p != null; p = p.next)
                p.observer = wrap.apply(p::complete);
        }
    }

    private final class CompletionStrand {
        private static final ThreadLocal<CompletionStrand> ACTIVE = new ThreadLocal<>();
        private final ConcurrentLinkedQueue<PublicSettlement> queue = new ConcurrentLinkedQueue<>();
        private final AtomicReference<Object> runner = new AtomicReference<>();
        // Only the runner touches the unconsumed suffix, including on reentry.
        private PublicSettlement head;

        void post(PublicSettlement batch) {
            queue.add(batch);
            schedule();
        }

        void settleOnClose(PublicSettlement settlement) {
            if (enterInline()) {
                queue.add(settlement);
                completeQueued(true);
            } else {
                post(settlement);
            }
        }

        private void schedule() {
            if (runner.get() != null)
                return;
            Submission ticket = new Submission();
            if (runner.compareAndSet(null, ticket))
                ForkJoinPool.commonPool().execute(ticket);
        }

        boolean hasQueued() {
            return head != null || !queue.isEmpty();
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
                while (head != null || (head = queue.poll()) != null) {
                    PublicSettlement current = head;
                    head = current.next;
                    current.next = null;
                    if (current.observer != null)
                        current.observer.run();
                    else
                        current.complete();
                }
            } finally {
                if (previous == null)
                    ACTIVE.remove();
                else
                    ACTIVE.set(previous);
                if (release) {
                    boolean remaining = head != null;
                    runner.set(null);
                    if (remaining || !queue.isEmpty())
                        schedule();
                    wakeWaiters();
                }
            }
        }

        private final class Submission extends RecursiveAction {
            private static final long serialVersionUID = 1L;

            @Override
            protected void compute() {
                try {
                    if (runner.compareAndSet(this, Thread.currentThread()))
                        completeQueued(true);
                } catch (RuntimeException | Error failure) {
                    Thread thread = Thread.currentThread();
                    Thread.UncaughtExceptionHandler handler = thread.getUncaughtExceptionHandler();
                    if (handler != null) {
                        try {
                            handler.uncaughtException(thread, failure);
                        } catch (Throwable ignored) {
                            // Match ForkJoinPool.execute(Runnable) exception reporting.
                        }
                    }
                }
            }
        }
    }

    private abstract static class PublicSettlement {
        private PublicSettlement next;
        private Runnable observer;

        abstract void complete();
    }

    private enum Delivery { CALLER, DRAIN, ASYNC, CLOSE }
    private enum Phase { CALL, PUBLISHING, WRITABLE, READY, REPLY, DONE }
    private static final int CANCEL_ADMISSION = 1;
    private static final int CANCEL_REPLY = 2;
    private static final int CLOSING = 4;

    // Identity distinguishes successive attempts even when a token repeats.
    private record AttemptState(Phase phase, long id, int claims) {
        boolean closing() {
            return (claims & CLOSING) != 0;
        }

        AttemptState claim(int bit) {
            return new AttemptState(phase, id, claims | bit);
        }
    }

    private static final AttemptState FIRST = new AttemptState(Phase.CALL, 0, 0);
    private static final AttemptState DONE = new AttemptState(Phase.DONE, 0, 0);
    private static final AttemptState FAILED = new AttemptState(Phase.DONE, 0, CLOSING);
    private static final VarHandle STATE;

    static {
        try {
            STATE = MethodHandles.lookup().findVarHandle(Pending.class, "state", AttemptState.class);
        } catch (ReflectiveOperationException failure) {
            throw new ExceptionInInitializerError(failure);
        }
    }

    private static final class Stage<V> extends CompletableFuture<V> {
        private volatile Pending<?> entry;
        private final int bit;

        Stage(Pending<?> entry, int bit) {
            this.entry = entry;
            this.bit = bit;
        }

        @Override
        public boolean cancel(boolean interrupt) {
            Pending<?> pending = entry;
            if (pending == null || isDone())
                return super.cancel(interrupt);
            while (true) {
                AttemptState current = pending.state;
                if (current.closing())
                    return isCancelled();
                if (current == DONE)
                    return super.cancel(interrupt);
                if (STATE.compareAndSet(pending, current, current.claim(bit))) {
                    // Native failure takes precedence over in-flight cancellation.
                    return current.phase == Phase.CALL || super.cancel(interrupt);
                }
            }
        }

        void cancelOnStrand() {
            if (!isDone())
                super.cancel(false);
        }
    }

    private final class Pending<T> extends PublicSettlement implements Bucket {
        private final long token;
        private final RoutingId target;
        private final int requestTimeoutMs;
        private final boolean privateReply;
        private volatile AttemptState state = FIRST;
        private volatile Thread joiner;
        private List<Message> retained = List.of();
        private final Stage<T> future;
        private Stage<Void> admitted;
        private Object terminalValue;
        private Throwable terminalFailure;
        private int cancellations;

        Pending(long token, PendingKind kind, RoutingId target,
                int requestTimeoutMs, boolean privateReply) {
            this.token = token;
            this.target = target;
            this.requestTimeoutMs = requestTimeoutMs;
            this.privateReply = privateReply;
            future = kind == PendingKind.REQUEST ? new Stage<>(this, CANCEL_REPLY) : null;
            if (future != null)
                admitted = new Stage<>(this, CANCEL_ADMISSION);
        }

        @Override
        public Pending<T> entry() {
            return this;
        }

        @Override
        public Bucket next() {
            return null;
        }

        MemorySegment context() {
            return MemorySegment.ofAddress(token);
        }

        void stage(List<Message> parts, long id) {
            if (admitted == null)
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

        // The publisher owns staging through the call. Freeze cancellation
        // claims, then order admission ahead of any reply or close outcome.
        void publish(Phase phase, long id, boolean retry) {
            AttemptState current;
            if (retry) {
                AttemptState publishing;
                do {
                    current = state;
                    publishing = new AttemptState(Phase.PUBLISHING, id, current.claims);
                } while (!STATE.compareAndSet(this, current, publishing));
                if (phase == Phase.REPLY)
                    releaseRetained();
                int claims = publishing.claims;
                if (phase == Phase.REPLY || (claims & ~CLOSING) != 0) {
                    enqueuePublicSettlement(new PublicSettlement() {
                        @Override
                        void complete() {
                            if ((claims & CANCEL_ADMISSION) != 0)
                                admitted.cancelOnStrand();
                            else if (phase == Phase.REPLY)
                                admitted.complete(null);
                            if ((claims & CANCEL_REPLY) != 0)
                                future.cancelOnStrand();
                        }
                    });
                    handoff();
                }
            } else if (phase == Phase.REPLY) {
                admitted.complete(null);
            }
            do {
                current = state;
                if (current.closing()) {
                    finish(null, terminated(), retry);
                    return;
                }
            } while (!STATE.compareAndSet(this, current, new AttemptState(phase, id, current.claims)));
            signalPublication();
        }

        AttemptState awaitPublication() {
            AttemptState current = state;
            if (current.phase != Phase.CALL && current.phase != Phase.PUBLISHING)
                return current;
            boolean interrupted = false;
            joiner = Thread.currentThread();
            while (true) {
                current = state;
                if (current.phase != Phase.CALL && current.phase != Phase.PUBLISHING)
                    break;
                LockSupport.park(this);
                interrupted |= Thread.interrupted();
            }
            joiner = null;
            if (interrupted)
                Thread.currentThread().interrupt();
            return current;
        }

        private void signalPublication() {
            Thread thread = joiner;
            if (thread != null)
                LockSupport.unpark(thread);
        }

        void capture(Object result) {
            AttemptState current = state;
            if (result instanceof Throwable failure) {
                finish(null, failure, true);
            } else if (result instanceof RequestCompletion reply) {
                if (current.phase == Phase.DONE) {
                    closeCapturedValue(reply);
                } else if (reply.completionId != current.id) {
                    closeCapturedValue(reply);
                    finish(null, new ZlinkRequestException(RequestResult.PROTOCOL_ERROR), true);
                } else if (reply.outcome instanceof Throwable failure) {
                    finish(null, failure, true);
                } else {
                    finish(reply.outcome, null, true);
                }
            } else {
                captureWritable((WritableCompletion) result);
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
                if ((current.claims & CANCEL_ADMISSION) != 0
                        && (future == null || (current.claims & CANCEL_REPLY) != 0)) {
                    finish(null, null, true);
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
                    finish(null, null, true);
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

        void terminate(boolean asynchronous) {
            while (true) {
                AttemptState current = state;
                if (current.phase == Phase.DONE || current.closing())
                    return;
                if (current.phase != Phase.CALL && current.phase != Phase.PUBLISHING) {
                    Delivery delivery = asynchronous ? Delivery.ASYNC : Delivery.CLOSE;
                    if (finishFrom(current, null, terminated(), delivery))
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
                if (finishFrom(current, value, failure, drain ? Delivery.DRAIN : Delivery.CALLER))
                    return;
            }
        }

        private boolean finishFrom(AttemptState current, Object value, Throwable failure,
                                   Delivery delivery) {
            if (!STATE.compareAndSet(this, current, failure == null ? DONE : FAILED))
                return false;
            signalPublication();
            pending.remove(this);
            terminalValue = value;
            terminalFailure = failure;
            if (current.phase != Phase.CALL || failure == null)
                cancellations = current.claims;
            try {
                releaseRetained();
            } catch (RuntimeException | Error closeFailure) {
                if (terminalFailure == null) {
                    terminalFailure = closeFailure;
                    closeCapturedValue(terminalValue);
                    terminalValue = null;
                } else if (terminalFailure != closeFailure) {
                    terminalFailure.addSuppressed(closeFailure);
                }
            }
            if (admitted == null)
                return true;
            switch (delivery) {
                case DRAIN -> {
                    if (privateReply)
                        complete();
                    else
                        enqueuePublicSettlement(this);
                }
                case ASYNC -> strand.post(this);
                case CLOSE -> strand.settleOnClose(this);
                case CALLER -> complete();
            }
            return true;
        }

        private void cancelStages(int claims) {
            if ((claims & CANCEL_ADMISSION) != 0)
                admitted.cancelOnStrand();
            if ((claims & CANCEL_REPLY) != 0)
                future.cancelOnStrand();
        }

        @Override
        void complete() {
            try {
                cancelStages(cancellations);
                if (terminalFailure != null) {
                    if (!admitted.isDone())
                        admitted.completeExceptionally(terminalFailure);
                    if (future != null)
                        future.completeExceptionally(terminalFailure);
                } else {
                    if (!admitted.isDone())
                        admitted.complete(null);
                    @SuppressWarnings("unchecked")
                    T typed = (T) terminalValue;
                    if (future != null && !future.complete(typed))
                        closeCapturedValue(typed);
                }
            } finally {
                admitted.entry = null;
                if (future != null)
                    future.entry = null;
                terminalValue = null;
                terminalFailure = null;
                if (future != null && !waiters.isEmpty())
                    wakeWaiters();
            }
        }
    }

    private static void closeCapturedValue(Object value) {
        if (value instanceof RequestCompletion completion) {
            value = completion.outcome();
        }
        if (!(value instanceof List<?> values)) {
            return;
        }
        @SuppressWarnings("unchecked")
        List<Message> parts = (List<Message>) values;
        Message.closeAll(parts);
    }
}
