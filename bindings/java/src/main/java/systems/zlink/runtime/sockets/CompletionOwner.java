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
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveAction;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/** Socket-local owner for Core pull completions and writable send retries. */
final class CompletionOwner implements AutoCloseable {
    private static final int SEND_ADMITTED = 0;
    private static final int SEND_NOT_FOUND = 801;
    private static final int SEND_NOT_CONNECTED = 802;
    private static final int RECV_DONT_WAIT = 1;
    private static final CompletionStage<Void> COMPLETED_ADMISSION =
        CompletableFuture.completedStage(null);
    private static final AtomicLong CLOSED_COMPLETIONS = new AtomicLong();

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
    private final ConcurrentHashMap<Long, Pending<?>> pending =
        new ConcurrentHashMap<>();
    private final SocketCore core;
    private final HashMap<Long, WritableCompletion> earlyWritable =
        new HashMap<>();
    // Core echoes user context in this socket's completion queue only.
    private long nextContext = 1L;
    private long[] unpublishedSends = new long[4];
    private int unpublishedSendCount;
    private final ReentrantLock drainLock = new ReentrantLock();
    private final ReentrantLock inlineDrainLock = new ReentrantLock();
    private final ConcurrentLinkedQueue<Pending<?>> retries =
        new ConcurrentLinkedQueue<>();
    private final CompletionStrand strand = new CompletionStrand();
    private PublicSettlement publicSettlementHead;
    private PublicSettlement publicSettlementTail;
    private boolean finalized;
    private Object publicOwner;

    CompletionOwner(NativeSocketRuntime socket, SocketCore core) {
        this.socket = Objects.requireNonNull(socket, "socket");
        this.core = Objects.requireNonNull(core, "core");
    }

    SendSubmission submitSend(RoutingId target, List<Message> parts) {
        MemorySegment handle = core.submitHandle();
        boolean hasPublicOwner = hasPublicOwner();
        long token = nextSendContextToken();
        SubmitAttempt attempt;
        List<Message> retained;
        try {
            attempt = submitPartsAttempt(handle, target, parts,
                SendFlags.DONT_WAIT.value(), 0,
                MemorySegment.ofAddress(token), true, false, 0L);
            if (attempt.result() == SubmitResult.OK) {
                if (attempt.completionId() != 0L) {
                    throw new ZlinkSubmitException(
                        SubmitResult.INTERNAL_ERROR);
                }
                discardUnpublishedSend(token);
                closeParts(parts);
                return new SendSubmissionValue(SubmitResult.OK,
                    COMPLETED_ADMISSION);
            }
            if (!isWritableWait(attempt)) {
                throw submitFailure(attempt);
            }
            if (!hasPublicOwner) {
                throw new ZlinkSubmitException(SubmitResult.INVALID_STATE);
            }
            retained = retainParts(parts);
        } catch (RuntimeException | Error failure) {
            discardUnpublishedSend(token);
            throw failure;
        }
        Pending<Void> state;
        boolean rejectClosed;
        synchronized (core.ownerLock) {
            removeUnpublishedSendLocked(token);
            state = new Pending<>(token, PendingKind.RETRY_SEND, target,
                retained, 0, false);
            state.armWritable(attempt.completionId());
            rejectClosed = core.isClosed();
            if (!rejectClosed)
                pending.put(token, state);
            core.ownerLock.notifyAll();
        }
        if (rejectClosed)
            state.rejectClosed();
        try {
            closeParts(parts);
        } catch (RuntimeException | Error failure) {
            state.reject(failure);
            throw failure;
        }
        return new SendSubmissionValue(SubmitResult.BACKPRESSURED,
            state.admitted);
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
            List.of(), timeoutMs, false);
        SubmitAttempt attempt;
        List<Message> retained;
        try {
            attempt = submitPartsAttempt(handle, target, parts,
                SendFlags.DONT_WAIT.value(), timeoutMs, state.context(),
                true, true, 0L);
            if (attempt.result() == SubmitResult.OK) {
                if (attempt.completionId() == 0L) {
                    throw new ZlinkSubmitException(
                        SubmitResult.INTERNAL_ERROR);
                }
                state.publishRequest(attempt.completionId());
                closeParts(parts);
                return new RequestSubmissionValue(SubmitResult.OK,
                    state.admitted, state.future);
            }
            if (!isWritableWait(attempt)) {
                throw submitFailure(attempt);
            }
            retained = retainParts(parts);
        } catch (RuntimeException | Error failure) {
            state.reject(failure);
            throw failure;
        }
        try {
            if (!state.retain(retained)) {
                closeParts(retained);
            }
            state.armWritable(attempt.completionId());
            closeParts(parts);
        } catch (RuntimeException | Error failure) {
            state.reject(failure);
            throw failure;
        }
        return new RequestSubmissionValue(SubmitResult.BACKPRESSURED,
            state.admitted, state.future);
    }

    List<Message> submitRequestBlocking(RoutingId target,
                                        List<Message> parts,
                                        Duration timeout) {
        MemorySegment handle = core.submitHandle();
        try {
            CompletionStrand active = CompletionStrand.ACTIVE.get();
            boolean crossStrand = active != null && active != strand;
            Pending<List<Message>> state = submitRequestWithFlags(handle, target, parts,
                timeout, SendFlags.NONE.value(), crossStrand);
            if (crossStrand) {
                drainCrossStrand(state);
            } else {
                drainInline(state);
            }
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
            state = register(PendingKind.REQUEST, null, List.of(), 0, privateReply);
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
            state.publishRequest(attempt.completionId());
        } catch (RuntimeException | Error failure) {
            if (state != null)
                state.reject(failure);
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
            return new SubmitAttempt(SubmitResult.OK, 0, id);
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
                                    List<Message> retained,
                                    int requestTimeoutMs, boolean privateReply) {
        synchronized (core.ownerLock) {
            core.ensureOpenForSubmitLocked();
            long token = nextContextTokenLocked();
            Pending<T> state = new Pending<>(token, kind, target, retained,
                requestTimeoutMs, privateReply);
            pending.put(token, state);
            return state;
        }
    }

    private long nextContextToken() {
        synchronized (core.ownerLock) {
            core.ensureOpenForSubmitLocked();
            long token = nextContextTokenLocked();
            return token;
        }
    }

    private long nextSendContextToken() {
        synchronized (core.ownerLock) {
            core.ensureOpenForSubmitLocked();
            long token = nextContextTokenLocked();
            if (unpublishedSendCount == unpublishedSends.length)
                unpublishedSends = Arrays.copyOf(unpublishedSends,
                    unpublishedSends.length * 2);
            unpublishedSends[unpublishedSendCount++] = token;
            return token;
        }
    }

    private void discardUnpublishedSend(long token) {
        synchronized (core.ownerLock) {
            removeUnpublishedSendLocked(token);
            if (earlyWritable.remove(token) != null)
                core.ownerLock.notifyAll();
        }
    }

    private void removeUnpublishedSendLocked(long token) {
        for (int i = 0; i < unpublishedSendCount; i++) {
            if (unpublishedSends[i] == token) {
                unpublishedSends[i] = unpublishedSends[--unpublishedSendCount];
                return;
            }
        }
    }

    private boolean unpublishedSendLocked(long token) {
        for (int i = 0; i < unpublishedSendCount; i++) {
            if (unpublishedSends[i] == token)
                return true;
        }
        return false;
    }

    private long nextContextTokenLocked() {
        long token;
        do {
            token = nextContext++;
        } while (token == 0L || pending.containsKey(token));
        return token;
    }

    int drain() {
        drainLock.lock();
        try {
            return drainLocked(true);
        } finally {
            finishDrain();
        }
    }

    private void finishDrain() {
        if (publicSettlementHead == null) {
            drainLock.unlock();
            return;
        }

        CompletionStrand.Submission submission = null;
        boolean completeInline;
        // Keep the handoff ordered with respect to the next capture.
        synchronized (strand) {
            PublicSettlement tail = publicSettlementTail;
            PublicSettlement head = detachPublicSettlements();
            drainLock.unlock();
            boolean schedule = strand.enqueue(head, tail);
            completeInline = schedule && strand.closed;
            if (completeInline)
                strand.runner = Thread.currentThread();
            else if (schedule)
                submission = strand.takeSubmission();
        }
        if (completeInline) {
            strand.completeQueued(true);
        } else if (submission != null) {
            ForkJoinPool.commonPool().execute(submission);
        }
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

    private void drainInline(Pending<List<Message>> target) {
        if (hasPublicOwner())
            return;
        // Wait without the native or ownership locks. A running continuation
        // can itself use a blocking terminal after the poller releases ownership.
        boolean acquired = strand.enterInline();
        inlineDrainLock.lock();
        try {
            if (hasPublicOwner())
                return;
            while (!target.future.isDone()) {
                drainLock.lock();
                try {
                    // A final public drain may have captured the target before
                    // the poller released ownership. Consume it before reading.
                    if (!strand.hasQueued()) {
                        receiveOneBlocking();
                        drainLocked(true);
                    }
                } catch (RuntimeException | Error failure) {
                    target.reject(failure, true);
                    throw failure;
                } finally {
                    synchronized (strand) {
                        if (publicSettlementHead != null) {
                            PublicSettlement tail = publicSettlementTail;
                            strand.enqueue(detachPublicSettlements(), tail);
                        }
                        drainLock.unlock();
                    }
                    strand.completeQueued(false);
                }
            }
        } finally {
            inlineDrainLock.unlock();
            if (acquired)
                strand.completeQueued(true);
        }
    }

    private void drainCrossStrand(Pending<List<Message>> target) {
        // Holding a user continuation on one strand must not wait for another
        // strand's user continuation. Only this call can observe its own reply.
        while (!target.future.isDone()) {
            drainLock.lock();
            try {
                if (hasPublicOwner())
                    return;
                if (!target.future.isDone()) {
                    receiveOneBlocking();
                    drainLocked(true);
                }
            } catch (RuntimeException | Error failure) {
                target.reject(failure, true);
                throw failure;
            } finally {
                finishDrain();
            }
        }
    }

    private void receiveOneBlocking() {
        if (core.isClosed())
            throw new IllegalStateException("socket is closed");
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
            capture(completion, true);
            return;
        }
    }

    private int drainLocked(boolean settleInline) {
        int progress = 0;
        MemorySegment handle = socket.handle();
        MemorySegment completion = NATIVE_SCRATCH.get().completion;
        while (!core.isClosed()) {
            int rc = Native.completionRecv(handle, completion,
                RECV_DONT_WAIT);
            if (rc == RecvResult.NO_DATA.value()) {
                Pending<?> state;
                while (!core.isClosed() && (state = retries.poll()) != null) {
                    if (!state.awaitingWritable())
                        continue;
                    if (state.kind == PendingKind.REQUEST)
                        retryRequest(state, settleInline);
                    else
                        retrySend(state, settleInline);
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
            if (capture(completion, settleInline))
                progress++;
        }
        return progress;
    }

    private boolean capture(MemorySegment completion, boolean settleInline) {
        Pending<?> state = null;
        Object result = null;
        boolean storedEarly = false;
        long token;
        try {
            MemorySegment context = completion.get(ValueLayout.ADDRESS,
                NativeLayouts.COMPLETION_CONTEXT_OFFSET);
            token = context.address();
            synchronized (core.ownerLock) {
                state = pending.get(token);
                if (state == null && unpublishedSendLocked(token)) {
                    WritableCompletion record = (WritableCompletion)
                        readResult(completion, false);
                    earlyWritable.put(token, record);
                    storedEarly = true;
                } else if (state != null
                           && state.kind != PendingKind.REQUEST) {
                    result = readResult(completion, false);
                }
            }
            if (state != null && state.kind == PendingKind.REQUEST
                    && state.awaitPublication())
                result = readResult(completion,
                    state.expectsRequestCompletion());
            else if (state != null && result == null)
                state = null;
        } finally {
            Native.completionClose(completion);
            CLOSED_COMPLETIONS.incrementAndGet();
        }
        if (storedEarly) {
            boolean interrupted = false;
            synchronized (core.ownerLock) {
                while (unpublishedSendLocked(token) && !core.isClosed()) {
                    try {
                        core.ownerLock.wait();
                    } catch (InterruptedException failure) {
                        interrupted = true;
                    }
                }
                result = earlyWritable.remove(token);
                if (!core.isClosed() && result != null)
                    state = pending.get(token);
            }
            if (interrupted)
                Thread.currentThread().interrupt();
        }
        if (state != null)
            state.capture(result, settleInline);
        return true;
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
                    outcome = List.of(replies);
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
        synchronized (core.ownerLock) {
            return publicOwner != null;
        }
    }

    private void ensurePublicOwner() {
        synchronized (core.ownerLock) {
            core.ensureOpenForSubmitLocked();
            if (publicOwner == null)
                throw new ZlinkSubmitException(SubmitResult.INVALID_STATE);
        }
    }

    boolean transferToPublic(Object claimant) {
        Objects.requireNonNull(claimant, "claimant");
        inlineDrainLock.lock();
        try {
            drainLock.lock();
            try {
                synchronized (core.ownerLock) {
                    if (core.isClosed())
                        throw new IllegalStateException("socket is closed");
                    if (publicOwner == claimant)
                        return false;
                    if (publicOwner != null)
                        throw new IllegalStateException(
                            "completion queue already has a public poller owner");
                    publicOwner = claimant;
                }
            } finally {
                drainLock.unlock();
            }
        } finally {
            inlineDrainLock.unlock();
        }
        return true;
    }

    void releasePublic(Object claimant) {
        Objects.requireNonNull(claimant, "claimant");
        drainLock.lock();
        try {
            synchronized (core.ownerLock) {
                if (publicOwner != claimant)
                    return;
                publicOwner = null;
            }
        } finally {
            drainLock.unlock();
        }
    }

    private void retrySend(Pending<?> untyped, boolean settleInline) {
        @SuppressWarnings("unchecked")
        Pending<Void> state = (Pending<Void>) untyped;
        if (!state.beginRetry()) {
            return;
        }
        SubmitAttempt attempt;
        try {
            MemorySegment handle = core.submitHandle();
            attempt = submitPartsAttempt(handle, state.target, state.retained,
                SendFlags.DONT_WAIT.value(), 0, state.context(), true,
                false, 0L);
        } catch (RuntimeException | Error failure) {
            state.finishRetry(true);
            state.reject(failure, settleInline);
            return;
        }

        boolean failed = attempt.result() != SubmitResult.OK
            && !isWritableWait(attempt);
        if (state.finishRetry(failed)) {
            return;
        }

        if (attempt.result() == SubmitResult.OK) {
            if (attempt.completionId() != 0L) {
                state.reject(new ZlinkSubmitException(
                    SubmitResult.INTERNAL_ERROR), settleInline);
                return;
            }
            state.completeSend(settleInline);
            return;
        }
        if (isWritableWait(attempt)) {
            state.armWritable(attempt.completionId());
        } else {
            state.reject(submitFailure(attempt), settleInline);
        }
    }

    private void retryRequest(Pending<?> untyped, boolean settleInline) {
        @SuppressWarnings("unchecked")
        Pending<List<Message>> state =
            (Pending<List<Message>>) untyped;
        if (!state.beginRetry()) {
            return;
        }
        SubmitAttempt attempt;
        try {
            MemorySegment handle = core.submitHandle();
            attempt = submitPartsAttempt(handle, state.target, state.retained,
                SendFlags.DONT_WAIT.value(), state.requestTimeoutMs,
                state.context(), true, true, 0L);
        } catch (RuntimeException | Error failure) {
            state.finishRetry(true);
            state.reject(failure, settleInline);
            return;
        }
        boolean failed = attempt.result() != SubmitResult.OK
            && !isWritableWait(attempt);
        if (state.finishRetry(failed)) {
            return;
        }

        if (attempt.result() == SubmitResult.OK) {
            if (attempt.completionId() == 0L) {
                state.reject(new ZlinkSubmitException(
                    SubmitResult.INTERNAL_ERROR), settleInline);
                return;
            }
            state.publishRequest(attempt.completionId(), settleInline);
            try {
                state.releaseRetained();
            } catch (RuntimeException | Error failure) {
                state.reject(failure, settleInline);
            }
            return;
        }
        if (isWritableWait(attempt)) {
            state.armWritable(attempt.completionId());
        } else {
            state.reject(submitFailure(attempt), settleInline);
        }
    }

    void rejectPendingClosed() {
        for (Pending<?> state : pending.values()) {
            state.rejectClosed();
        }
    }

    @Override
    public void close() {
        synchronized (core.ownerLock) {
            if (finalized)
                return;
            finalized = true;
            publicOwner = this;
            core.ownerLock.notifyAll();
        }
        rejectPendingClosed();
        pending.clear();
        synchronized (core.ownerLock) {
            earlyWritable.clear();
        }
        retries.clear();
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

    static long closedCompletionCount() {
        return CLOSED_COMPLETIONS.get();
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

    // Test seam. Wrap captured settlements so tests can observe each complete()
    // invocation, including attempts a CompletableFuture would ignore.
    void wrapQueuedSettlements(java.util.function.UnaryOperator<Runnable> wrap) {
        synchronized (strand) {
            PublicSettlement original = strand.head;
            strand.head = null;
            strand.tail = null;
            while (original != null) {
                Runnable completion = wrap.apply(original::complete);
                PublicSettlement observed = new PublicSettlement() {
                    @Override
                    void complete() {
                        completion.run();
                    }
                };
                strand.enqueue(observed, observed);
                original = original.next;
            }
        }
    }

    private static final class CompletionStrand {
        private static final Object SCHEDULED = new Object();
        private static final ThreadLocal<CompletionStrand> ACTIVE = new ThreadLocal<>();

        private PublicSettlement head;
        private PublicSettlement tail;
        // Guarded by this monitor. An active runner is represented by its thread.
        private Object runner;
        private boolean closed;
        private Submission cachedSubmission;

        // Called with the strand monitor held. The existing nodes form the FIFO.
        boolean enqueue(PublicSettlement batch, PublicSettlement last) {
            if (tail == null) {
                head = batch;
            } else {
                tail.next = batch;
            }
            tail = last;
            if (runner != null)
                return false;
            runner = SCHEDULED;
            return true;
        }

        synchronized boolean hasQueued() {
            return head != null;
        }

        // Called with the strand monitor held. The runner can release the queue
        // before ForkJoinPool finishes the task.
        private Submission takeSubmission() {
            if (cachedSubmission == null || !cachedSubmission.isDone())
                cachedSubmission = new Submission();
            else
                cachedSubmission.reinitialize();
            return cachedSubmission;
        }

        private void runScheduled() {
            synchronized (this) {
                if (runner != SCHEDULED)
                    return;
                runner = Thread.currentThread();
            }
            completeQueued(true);
        }

        boolean enterInline() {
            Thread current = Thread.currentThread();
            boolean interrupted = false;
            synchronized (this) {
                if (runner == current)
                    return false;
                while (runner != null) {
                    try {
                        wait();
                    } catch (InterruptedException failure) {
                        interrupted = true;
                    }
                }
                runner = current;
            }
            if (interrupted)
                current.interrupt();
            return true;
        }

        void close() {
            boolean acquired;
            synchronized (this) {
                closed = true;
                Thread current = Thread.currentThread();
                acquired = runner == SCHEDULED;
                if (acquired)
                    runner = current;
                if (runner != current)
                    return;
                // An active runner on another thread finishes its own queue.
                // Waiting for user code here could deadlock a closing caller.
            }
            completeQueued(acquired);
        }

        void completeQueued(boolean releaseWhenEmpty) {
            CompletionStrand previous = ACTIVE.get();
            ACTIVE.set(this);
            try {
                runQueue(releaseWhenEmpty);
            } finally {
                if (previous == null) {
                    ACTIVE.remove();
                } else {
                    ACTIVE.set(previous);
                }
            }
        }

        private void runQueue(boolean releaseWhenEmpty) {
            while (true) {
                PublicSettlement next;
                synchronized (this) {
                    next = head;
                    if (next == null) {
                        if (releaseWhenEmpty) {
                            runner = null;
                            notifyAll();
                        }
                        return;
                    }
                    head = next.next;
                    if (head == null)
                        tail = null;
                    next.next = null;
                }
                try {
                    next.complete();
                } catch (RuntimeException | Error failure) {
                    if (releaseWhenEmpty)
                        resumeAfterFailure();
                    throw failure;
                }
            }
        }

        private void resumeAfterFailure() {
            Submission submission;
            synchronized (this) {
                submission = head == null ? null : takeSubmission();
                runner = submission == null ? null : SCHEDULED;
                notifyAll();
            }
            if (submission != null)
                ForkJoinPool.commonPool().execute(submission);
        }

        private final class Submission extends RecursiveAction {
            private static final long serialVersionUID = 1L;

            @Override
            protected void compute() {
                try {
                    runScheduled();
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

        abstract void complete();
    }

    private final class Pending<T> extends PublicSettlement {
        private final long token;
        private final PendingKind kind;
        private final RoutingId target;
        private List<Message> retained;
        private final int requestTimeoutMs;
        private final CompletableFuture<T> future = new CompletableFuture<>();
        private final CompletableFuture<Void> admitted =
            new CompletableFuture<>() {
                @Override
                public boolean cancel(boolean mayInterruptIfRunning) {
                    synchronized (Pending.this) {
                        if (kind == PendingKind.RETRY_SEND
                                && retryActive) {
                            cancelRequested = true;
                            return true;
                        }
                    }
                    boolean cancelled = super.cancel(mayInterruptIfRunning);
                    if (cancelled && kind == PendingKind.RETRY_SEND) {
                        abandonSend();
                    }
                    return cancelled;
                }
            };
        private boolean published;
        private boolean dispatched;
        private long completionId;
        private boolean requestAdmitted;
        // A cross-strand blocking request's stages are private to submitRequestBlocking.
        private final boolean privateReply;
        private Object terminalValue;
        private Throwable terminalFailure;
        private boolean retryActive;
        private boolean cancelRequested;
        private boolean closeRequested;

        Pending(long token, PendingKind kind, RoutingId target,
                List<Message> retained, int requestTimeoutMs, boolean privateReply) {
            this.token = token;
            this.kind = kind;
            this.target = target;
            this.retained = retained;
            this.requestTimeoutMs = requestTimeoutMs;
            this.privateReply = privateReply;
        }

        MemorySegment context() {
            return MemorySegment.ofAddress(token);
        }

        void publishRequest(long id) {
            publishRequest(id, false);
        }

        void publishRequest(long id, boolean settleInline) {
            boolean completeAdmission;
            synchronized (this) {
                if (dispatched) {
                    return;
                }
                completionId = id;
                published = true;
                completeAdmission = !requestAdmitted;
                requestAdmitted = true;
                notifyAll();
            }
            if (completeAdmission) {
                completeAdmission(settleInline);
            }
        }

        /** Keeps the message copies for the WRITABLE resubmission. */
        synchronized boolean retain(List<Message> parts) {
            if (dispatched) {
                return false;
            }
            retained = parts;
            return true;
        }

        void armWritable(long id) {
            synchronized (this) {
                if (dispatched) {
                    return;
                }
                completionId = id;
                published = true;
                if (kind == PendingKind.REQUEST)
                    requestAdmitted = false;
                notifyAll();
            }
        }

        /**
         * Joins a record the drain read before the submit result was
         * published (async model 5). Only this entry's monitor is held, so
         * concurrent submits and other entries are not blocked.
         *
         * @return false when the entry ended first and the record is unmatched
         */
        boolean awaitPublication() {
            boolean interrupted = false;
            synchronized (this) {
                while (!published && !dispatched) {
                    try {
                        wait();
                    } catch (InterruptedException failure) {
                        interrupted = true;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
                return !dispatched;
            }
        }

        void capture(Object value, boolean settleInline) {
            if (value instanceof RequestCompletion) {
                captureRequest(value, settleInline);
            } else {
                captureWritable(value, settleInline);
            }
        }

        private void captureRequest(Object capturedResult,
                                    boolean settleInline) {
            long expectedId;
            synchronized (this) {
                if (dispatched) {
                    closeCapturedValue(capturedResult);
                    return;
                }
                expectedId = completionId;
            }
            RequestCompletion completion = (RequestCompletion) capturedResult;
            if (completion.completionId() != expectedId) {
                ZlinkRequestException failure =
                        new ZlinkRequestException(RequestResult.PROTOCOL_ERROR);
                try {
                    closeCapturedValue(completion.outcome());
                } catch (RuntimeException | Error closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                settle(null, failure, settleInline);
                return;
            }
            capturedResult = completion.outcome();
            if (capturedResult instanceof Throwable failure) {
                settle(null, failure, settleInline);
            } else {
                settle(capturedResult, null, settleInline);
            }
        }

        private void captureWritable(Object value, boolean settleInline) {
            if (!(value instanceof WritableCompletion completion)) {
                reject(new ZlinkSubmitException(
                    SubmitResult.INTERNAL_ERROR), settleInline);
                return;
            }

            Throwable failure = null;
            synchronized (this) {
                if (dispatched) {
                    return;
                }
                if (completion.kind() != CompletionKind.WRITABLE.value()
                        || completion.completionId() != completionId
                        || completion.context() != token) {
                    failure = new ZlinkSubmitException(
                        SubmitResult.INTERNAL_ERROR);
                } else if (completion.sendResult() == SEND_NOT_FOUND
                           || completion.sendResult() == SEND_NOT_CONNECTED) {
                    failure = writableFailure(completion.sendResult(),
                                              completion.terminalErrno());
                } else if (completion.sendResult() != SEND_ADMITTED) {
                    failure = new ZlinkSubmitException(
                        SubmitResult.INTERNAL_ERROR,
                        NativeErrno.EPROTO);
                }
            }
            if (failure != null) {
                reject(failure, settleInline);
            } else {
                // Core requires the current queue to reach NO_DATA before
                // a WRITABLE token can trigger another native submission.
                retries.add(this);
            }
        }

        synchronized boolean expectsRequestCompletion() {
            return kind == PendingKind.REQUEST && requestAdmitted;
        }

        void releaseRetained() {
            List<Message> released;
            synchronized (this) {
                released = retained;
                retained = List.of();
            }
            closeParts(released);
        }

        void abandonSend() {
            if (prepareSettlement(null, null)) {
                complete();
            }
        }

        synchronized boolean beginRetry() {
            if (core.isClosed() || dispatched || (kind == PendingKind.RETRY_SEND
                    && admitted.isCancelled())) {
                return false;
            }
            retryActive = true;
            return true;
        }

        boolean finishRetry(boolean failed) {
            boolean cancel;
            boolean close;
            synchronized (this) {
                retryActive = false;
                cancel = cancelRequested && !failed;
                close = closeRequested;
                cancelRequested = false;
                closeRequested = false;
            }
            if (cancel) {
                admitted.cancel(false);
            } else if (close) {
                rejectClosed();
            }
            return cancel || close;
        }

        void completeSend(boolean inline) {
            settle(null, null, inline);
        }

        private void completeAdmission(boolean inline) {
            if (inline) {
                enqueuePublicSettlement(new PublicSettlement() {
                    @Override
                    void complete() {
                        admitted.complete(null);
                    }
                });
            } else {
                admitted.complete(null);
            }
        }

        void reject(Throwable failure) {
            settle(null, Objects.requireNonNull(failure, "failure"), false);
        }

        void reject(Throwable failure, boolean inline) {
            settle(null, Objects.requireNonNull(failure, "failure"), inline);
        }

        private void settle(Object value, Throwable failure, boolean inline) {
            if (!prepareSettlement(value, failure)) {
                return;
            }
            if (inline && !privateReply) {
                enqueuePublicSettlement(this);
            } else {
                complete();
            }
        }

        private boolean prepareSettlement(Object value, Throwable failure) {
            synchronized (this) {
                if (dispatched) {
                    return false;
                }
                dispatched = true;
                terminalValue = value;
                terminalFailure = failure;
                notifyAll();
            }
            pending.remove(token, this);
            try {
                releaseRetained();
            } catch (RuntimeException | Error closeFailure) {
                if (terminalFailure == null) {
                    terminalFailure = closeFailure;
                    try {
                        closeCapturedValue(terminalValue);
                    } catch (RuntimeException | Error valueCloseFailure) {
                        if (valueCloseFailure != closeFailure)
                            closeFailure.addSuppressed(valueCloseFailure);
                    }
                    terminalValue = null;
                } else if (terminalFailure != closeFailure) {
                    terminalFailure.addSuppressed(closeFailure);
                }
            }
            return true;
        }

        @Override
        void complete() {
            try {
                if (terminalFailure != null) {
                    admitted.completeExceptionally(terminalFailure);
                    future.completeExceptionally(terminalFailure);
                } else {
                    admitted.complete(null);
                    @SuppressWarnings("unchecked")
                    T typed = (T) terminalValue;
                    future.complete(typed);
                }
            } finally {
                terminalValue = null;
                terminalFailure = null;
            }
        }

        synchronized boolean awaitingWritable() {
            return published && !dispatched
                && (kind != PendingKind.REQUEST || !requestAdmitted);
        }

        void rejectClosed() {
            synchronized (this) {
                if (retryActive) {
                    closeRequested = true;
                    return;
                }
            }
            if (kind == PendingKind.REQUEST) {
                reject(new ZlinkRequestException(RequestResult.TERMINATED,
                    NativeErrno.ESHUTDOWN));
            } else {
                reject(new ZlinkSubmitException(SubmitResult.TERMINATED,
                    NativeErrno.ESHUTDOWN));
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
