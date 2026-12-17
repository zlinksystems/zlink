/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static java.lang.foreign.ValueLayout.*;
import static org.junit.jupiter.api.Assertions.*;

import java.lang.foreign.*;
import java.lang.invoke.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import systems.zlink.TestSupport;
import systems.zlink.contracts.errors.CloseResult;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.sockets.*;
import systems.zlink.runtime.nativeapi.*;

/** Installs scripted Core ABI outcomes only in a disposable probe JVM. */
final class CompletionNativeFixture {
    private static final int PROBE_OUTPUT_TAIL_LIMIT = 16 * 1024; // Keep JUnit diagnostics bounded while retaining the final assertion/stack trace.

    static class RecordCounter implements CompletionOwner.Observer {
        private final java.util.concurrent.atomic.AtomicInteger closed =
            new java.util.concurrent.atomic.AtomicInteger();

        @Override
        public void recordClosed() {
            closed.incrementAndGet();
        }

        int count() {
            return closed.get();
        }
    }

    record Attempt(SubmitResult result, int errno, long id, boolean block) {
        Attempt(SubmitResult result, int errno, long id) {
            this(result, errno, id, false);
        }
    }

    record UnreliableSubmission(byte[] rid, int channel, int generation, int headerLength,
                                byte[] body, long targetAddress, long bodyAddress) {}

    Attempt unreliableAttempt = new Attempt(SubmitResult.OK, 0, 0);
    UnreliableSubmission unreliableSubmission;
    boolean unreliableReceive = true;
    byte[] udpInfoInput;
    final Map<Integer, byte[]> udpOptions = new LinkedHashMap<>();
    private MethodHandle coreStreamOption;

    record Submission(long context, long id, boolean request, byte[] rid) {}
    record Record(int kind, Submission submission, int result, int errno) {}

    final Queue<Attempt> attempts = new ConcurrentLinkedQueue<>();
    final Queue<Record> completions = new ConcurrentLinkedQueue<>();
    final List<Submission> submissions = new CopyOnWriteArrayList<>();
    final List<String> order = new CopyOnWriteArrayList<>();
    volatile CountDownLatch admissionEntered = new CountDownLatch(1);
    volatile CountDownLatch releaseAdmission = new CountDownLatch(1);
    boolean omitRidEcho;
    volatile boolean blockStreamReceive;
    final CountDownLatch streamReceiveReturned = new CountDownLatch(1);
    final CountDownLatch releaseStreamReceive = new CountDownLatch(1);
    final java.util.concurrent.atomic.AtomicInteger pollerDestroyBusy =
        new java.util.concurrent.atomic.AtomicInteger();
    final java.util.concurrent.atomic.AtomicInteger pollerWaitCalls =
        new java.util.concurrent.atomic.AtomicInteger();
    final java.util.concurrent.atomic.AtomicLong firstWaitErrorOut =
        new java.util.concurrent.atomic.AtomicLong();
    final java.util.concurrent.atomic.AtomicLong overlappingWaitErrorOut =
        new java.util.concurrent.atomic.AtomicLong();
    final java.util.concurrent.atomic.AtomicInteger pollerDestroyCalls =
        new java.util.concurrent.atomic.AtomicInteger();
    final java.util.concurrent.atomic.AtomicInteger pollerAddCalls =
        new java.util.concurrent.atomic.AtomicInteger();
    CompletionBarrier afterFirstAdd;
    CompletionBarrier afterWait;
    final java.util.concurrent.atomic.AtomicInteger ctxTermCalls =
        new java.util.concurrent.atomic.AtomicInteger();
    final java.util.concurrent.atomic.AtomicInteger ctxTermInterrupted =
        new java.util.concurrent.atomic.AtomicInteger();
    /** Holds each ctx_term call so concurrent closers overlap. */
    volatile long ctxTermDelayMs;
    /** Only the first term reaches Core; later calls return OK without it. */
    volatile boolean ctxTermForwardFirstOnly;
    private MethodHandle corePollerAdd;
    private MethodHandle corePollerDestroy;
    private MethodHandle corePollerWait;
    private MethodHandle coreCtxTerm;
    private MethodHandle coreClose;
    volatile boolean closeBusyDuringAdmission;
    private MethodHandle coreSend;
    private MethodHandle coreMultipartClose;
    final List<Long> closedStagingSlots = new ArrayList<>();
    /** Sends reach Core instead of the scripted attempts. */
    volatile boolean passthroughSends;
    private final Map<String, MethodHandle> coreReceives = new HashMap<>();
    private final Map<String, Queue<int[]>> receiveFaults = new ConcurrentHashMap<>();
    volatile boolean unexpectedSubmit;
    volatile boolean admissionInterrupted;
    private final Arena arena = Arena.ofShared();
    private final MethodHandle errnoLocation;
    private int closedRecords;

    CompletionNativeFixture() throws Throwable {
        this(Set.of());
    }

    CompletionNativeFixture(Set<String> scripted) throws Throwable {
        // Replace the loader's existing lookup before Native initializes. All
        // unlisted symbols still resolve to the selected local Core library.
        Class<?> loader = Class.forName("systems.zlink.runtime.nativeapi.LibraryLoader");
        var lookupMethod = loader.getDeclaredMethod("lookup");
        lookupMethod.setAccessible(true);
        SymbolLookup core = (SymbolLookup) lookupMethod.invoke(null);
        Linker linker = Linker.nativeLinker();
        String errnoSymbol = System.getProperty("os.name").startsWith("Windows")
            ? "_errno" : "__errno_location";
        errnoLocation = linker.downcallHandle(linker.defaultLookup()
            .find(errnoSymbol).orElseThrow(), FunctionDescriptor.of(ADDRESS));
        Map<String, MemorySegment> replacements = new HashMap<>();
        coreSend = linker.downcallHandle(core.find("zlink_send").orElseThrow(),
            FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, JAVA_LONG, JAVA_INT, ADDRESS,
                ADDRESS));
        replace(replacements, "zlink_send", "send", FunctionDescriptor.of(JAVA_INT,
            ADDRESS, ADDRESS, JAVA_LONG, JAVA_INT, ADDRESS, ADDRESS));
        replace(replacements, "zlink_send_rid", "sendRid", FunctionDescriptor.of(JAVA_INT,
            ADDRESS, ADDRESS, ADDRESS, JAVA_LONG, JAVA_INT, ADDRESS, ADDRESS));
        replace(replacements, "zlink_request", "request", FunctionDescriptor.of(JAVA_INT,
            ADDRESS, ADDRESS, ADDRESS, JAVA_LONG, JAVA_INT, JAVA_INT, ADDRESS, ADDRESS));
        replace(replacements, "zlink_reply", "reply", FunctionDescriptor.of(JAVA_INT,
            ADDRESS, ADDRESS, JAVA_LONG, ADDRESS, JAVA_LONG));
        replace(replacements, "zlink_disconnect_rid", "disconnect", FunctionDescriptor.of(JAVA_INT,
            ADDRESS, ADDRESS));
        replace(replacements, "zlink_completion_recv", "recv", FunctionDescriptor.of(JAVA_INT,
            ADDRESS, ADDRESS, JAVA_INT));
        replace(replacements, "zlink_completion_close", "closeRecord", FunctionDescriptor.ofVoid(ADDRESS));
        FunctionDescriptor handleClose = FunctionDescriptor.of(JAVA_INT, ADDRESS);
        coreClose = linker.downcallHandle(
            core.find("zlink_close").orElseThrow(), handleClose);
        replace(replacements, "zlink_close", "closeSocket", handleClose);
        corePollerDestroy = linker.downcallHandle(
            core.find("zlink_poller_destroy").orElseThrow(), handleClose);
        replace(replacements, "zlink_poller_destroy", "pollerDestroy", handleClose);
        FunctionDescriptor add = FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, ADDRESS, JAVA_SHORT);
        corePollerAdd = linker.downcallHandle(core.find("zlink_poller_add").orElseThrow(), add);
        replace(replacements, "zlink_poller_add", "pollerAdd", add);
        FunctionDescriptor pollerWaitDescriptor = FunctionDescriptor.of(
            JAVA_INT, ADDRESS, ADDRESS, JAVA_INT, JAVA_LONG, ADDRESS);
        corePollerWait = linker.downcallHandle(
            core.find("zlink_poller_wait").orElseThrow(), pollerWaitDescriptor);
        replace(replacements, "zlink_poller_wait", "pollerWait",
            pollerWaitDescriptor);
        coreCtxTerm = linker.downcallHandle(core.find("zlink_ctx_term").orElseThrow(),
            handleClose);
        replace(replacements, "zlink_ctx_term", "ctxTerm", handleClose);
        receive(core, linker, replacements, "zlink_recv", "recvData", FunctionDescriptor.of(
            JAVA_INT, ADDRESS, ADDRESS, ADDRESS, JAVA_LONG, ADDRESS, JAVA_INT));
        receive(core, linker, replacements, "zlink_router_recv", "routerRecv",
            FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, ADDRESS, ADDRESS, JAVA_LONG,
                ADDRESS, JAVA_INT));
        receive(core, linker, replacements, "zlink_subscribe", "subscribeRecv",
            FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, ADDRESS, JAVA_LONG, ADDRESS,
                ADDRESS, JAVA_LONG, ADDRESS, JAVA_INT));
        receive(core, linker, replacements, "zlink_xpub_recv", "xpubRecv",
            FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, ADDRESS, ADDRESS, JAVA_LONG,
                ADDRESS, JAVA_INT));
        receive(core, linker, replacements, "zlink_stream_recv_packet", "streamRecv",
            FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, ADDRESS, ADDRESS, JAVA_INT));
        if (scripted.contains("zlink_multipart_close")) {
            var closeParts = FunctionDescriptor.ofVoid(ADDRESS, JAVA_LONG);
            coreMultipartClose = linker.downcallHandle(
                core.find("zlink_multipart_close").orElseThrow(), closeParts);
            replace(replacements, "zlink_multipart_close", "closeStaging", closeParts);
        }
        FunctionDescriptor streamOption = FunctionDescriptor.of(JAVA_INT, ADDRESS,
            JAVA_INT, ADDRESS, JAVA_LONG);
        coreStreamOption = linker.downcallHandle(
            core.find("zlink_set_stream_option").orElseThrow(), streamOption);
        replace(replacements, "zlink_set_stream_option", "setStreamOption", streamOption);
        replace(replacements, "zlink_stream_send_unreliable", "streamSendUnreliable",
            FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, JAVA_INT, JAVA_INT,
                JAVA_INT, ADDRESS, JAVA_LONG));
        replace(replacements, "zlink_stream_get_udp_message_info", "streamUdpMessageInfo",
            FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS));
        if (!scripted.isEmpty())
            replacements.keySet().retainAll(scripted);
        var lookupField = loader.getDeclaredField("LOOKUP");
        lookupField.setAccessible(true);
        lookupField.set(null, (SymbolLookup) name -> {
            MemorySegment symbol = replacements.get(name);
            return symbol == null ? core.find(name) : Optional.of(symbol);
        });
    }

    private void closeStaging(MemorySegment parts, long count) throws Throwable {
        long stride = NativeLayouts.MESSAGE_LAYOUT.byteSize();
        for (long i = 0; i < count; i++) {
            closedStagingSlots.add(parts.address() + i * stride);
        }
        coreMultipartClose.invokeExact(parts, count);
    }

    private int setStreamOption(MemorySegment stream, int option, MemorySegment value, long size)
            throws Throwable {
        if (option == 0x3503 || option == 0x3504 || option == 0x3505 || option == 0x3507) {
            udpOptions.put(option, value.equals(MemorySegment.NULL)
                ? null : value.reinterpret(size).toArray(JAVA_BYTE));
            return ConfigResult.OK.value();
        }
        return (int) coreStreamOption.invokeExact(stream, option, value, size);
    }

    private int streamSendUnreliable(
            MemorySegment stream, MemorySegment rid, int channel, int generation,
            int headerLength, MemorySegment body, long size) throws Throwable {
        unreliableSubmission = new UnreliableSubmission(
            NativeRoutingIds.read(rid).toBytes(), channel, generation, headerLength,
            body.reinterpret(size).toArray(JAVA_BYTE), rid.address(), body.address());
        errno(unreliableAttempt.errno());
        return unreliableAttempt.result().value();
    }

    private int streamUdpMessageInfo(MemorySegment header, MemorySegment output) {
        MemorySegment info = output.reinterpret(12);
        udpInfoInput = info.toArray(JAVA_BYTE);
        if (unreliableReceive) {
            info.set(JAVA_INT, 4, -1);
            info.set(JAVA_SHORT, 8, (short) 0xffff);
            info.set(JAVA_BYTE, 10, (byte) 0xff);
            info.set(JAVA_BYTE, 11, (byte) 1);
        }
        return ConfigResult.OK.value();
    }

    private void replace(Map<String, MemorySegment> replacements, String symbol,
                         String method, FunctionDescriptor descriptor) throws ReflectiveOperationException {
        MethodHandle handle = MethodHandles.lookup().findVirtual(getClass(), method,
            descriptor.toMethodType()).bindTo(this);
        replacements.put(symbol, Linker.nativeLinker().upcallStub(handle, descriptor, arena));
    }

    // Receive symbols are scripted only for blocking calls: the DONT_WAIT
    // critical downcalls of the same symbols must not reach an upcall.
    private void receive(SymbolLookup core, Linker linker,
                         Map<String, MemorySegment> replacements, String symbol,
                         String method, FunctionDescriptor descriptor)
            throws ReflectiveOperationException {
        coreReceives.put(symbol, linker.downcallHandle(core.find(symbol).orElseThrow(),
            descriptor));
        replace(replacements, symbol, method, descriptor);
    }

    /** The next call of {@code symbol} returns {@code result} with {@code errno}. */
    void receiveFault(String symbol, RecvResult result, int errno) {
        receiveFaults.computeIfAbsent(symbol, ignored -> new ConcurrentLinkedQueue<>())
            .add(new int[] {result.value(), errno});
    }

    private int scriptedReceive(String symbol, Object... args) throws Throwable {
        Queue<int[]> faults = receiveFaults.get(symbol);
        int[] fault = faults == null ? null : faults.poll();
        if (fault != null) {
            errno(fault[1]);
            return fault[0];
        }
        return (int) coreReceives.get(symbol).invokeWithArguments(args);
    }

    private int streamRecv(MemorySegment socket, MemorySegment rid,
                           MemorySegment header, MemorySegment body, int flags) throws Throwable {
        if (!blockStreamReceive) {
            return scriptedReceive("zlink_stream_recv_packet", socket, rid, header, body, flags);
        }
        // Script the Core return boundary. The borrowed RID stays allocated even
        // if the unfixed binding accepts close, so the negative test is safe.
        MemorySegment borrowed = NativeRoutingIds.allocateBytes(arena, new byte[] {4, 5, 6});
        rid.reinterpret(ADDRESS.byteSize()).set(ADDRESS, 0, borrowed);
        streamReceiveReturned.countDown();
        releaseStreamReceive.await();
        return RecvResult.OK.value();
    }

    private int recvData(MemorySegment s, MemorySegment rid, MemorySegment parts,
                         long capacity, MemorySegment count, int flags) throws Throwable {
        return scriptedReceive("zlink_recv", s, rid, parts, capacity, count, flags);
    }

    private int routerRecv(MemorySegment s, MemorySegment rid, MemorySegment token,
                           MemorySegment parts, long capacity, MemorySegment count,
                           int flags) throws Throwable {
        return scriptedReceive("zlink_router_recv", s, rid, token, parts, capacity, count,
            flags);
    }

    private int subscribeRecv(MemorySegment s, MemorySegment rid, MemorySegment topic,
                              long topicCapacity, MemorySegment topicLength,
                              MemorySegment parts, long capacity, MemorySegment count,
                              int flags) throws Throwable {
        return scriptedReceive("zlink_subscribe", s, rid, topic, topicCapacity, topicLength,
            parts, capacity, count, flags);
    }

    private int xpubRecv(MemorySegment s, MemorySegment rid, MemorySegment subscribed,
                         MemorySegment topic, long topicCapacity, MemorySegment topicLength,
                         int flags) throws Throwable {
        return scriptedReceive("zlink_xpub_recv", s, rid, subscribed, topic, topicCapacity,
            topicLength, flags);
    }

    private void errno(int value) throws Throwable {
        ((MemorySegment) errnoLocation.invokeExact()).reinterpret(JAVA_INT.byteSize())
            .set(JAVA_INT, 0, value);
    }

    private int closeSocket(MemorySegment socket) throws Throwable {
        if (closeBusyDuringAdmission && admissionEntered.getCount() == 0
                && releaseAdmission.getCount() != 0) {
            // Enum initialization must finish before setting the upcall's errno.
            int result = CloseResult.BUSY.value();
            errno(NativeErrno.EBUSY);
            return result;
        }
        return (int) coreClose.invokeExact(socket);
    }

    /** Re-arms the one-shot latches used by a blocking attempt. */
    void armAdmissionGate() {
        admissionEntered = new CountDownLatch(1);
        releaseAdmission = new CountDownLatch(1);
    }

    private int submit(MemorySegment parts, long partCount, MemorySegment context,
                       MemorySegment idOut, boolean request, MemorySegment rid) throws Throwable {
        long partSize = NativeLayouts.MESSAGE_LAYOUT.byteSize();
        parts = parts.reinterpret(Math.multiplyExact(partSize, partCount));
        for (long index = 0; index < partCount; index++) {
            NativeMessage.messageClose(parts.asSlice(index * partSize,
                partSize));
        }
        Attempt attempt = attempts.poll();
        if (attempt == null) {
            unexpectedSubmit = true;
            errno(NativeErrno.EINVAL);
            return SubmitResult.INTERNAL_ERROR.value();
        }
        order.add("submit:" + attempt.id());
        submissions.add(new Submission(context.address(), attempt.id(), request,
            rid.equals(MemorySegment.NULL) ? null : rid.reinterpret(
                NativeLayouts.ROUTING_ID_LAYOUT.byteSize()).toArray(JAVA_BYTE)));
        if (attempt.block()) {
            admissionEntered.countDown();
            try {
                releaseAdmission.await();
            } catch (InterruptedException interrupted) {
                admissionInterrupted = true;
                Thread.currentThread().interrupt();
            }
        }
        if (!idOut.equals(MemorySegment.NULL))
            idOut.reinterpret(JAVA_LONG.byteSize()).set(JAVA_LONG, 0, attempt.id());
        errno(attempt.errno());
        return attempt.result().value();
    }

    private int send(MemorySegment socket, MemorySegment parts, long partCount, int flags,
                     MemorySegment context, MemorySegment idOut) throws Throwable {
        if (passthroughSends)
            return (int) coreSend.invokeExact(socket, parts, partCount, flags, context, idOut);
        return submit(parts, partCount, context, idOut, false,
            MemorySegment.NULL);
    }

    private int sendRid(MemorySegment socket, MemorySegment rid, MemorySegment parts,
                        long partCount, int flags, MemorySegment context,
                        MemorySegment idOut) throws Throwable {
        return submit(parts, partCount, context, idOut, false, rid);
    }

    private int request(MemorySegment socket, MemorySegment rid, MemorySegment parts,
                        long partCount, int flags, int timeout, MemorySegment context,
                        MemorySegment idOut) throws Throwable {
        return submit(parts, partCount, context, idOut, true, rid);
    }

    private int reply(MemorySegment socket, MemorySegment rid, long token,
                      MemorySegment parts, long partCount) throws Throwable {
        return submit(parts, partCount, MemorySegment.NULL,
            MemorySegment.NULL, false, rid);
    }

    private int disconnect(MemorySegment socket, MemorySegment rid) {
        order.add("disconnect");
        return 0;
    }

    private int recv(MemorySegment socket, MemorySegment output, int flags) throws Throwable {
        Record record = completions.poll();
        if (record == null) {
            order.add("recv:NO_DATA");
            errno(NativeErrno.EAGAIN);
            return RecvResult.NO_DATA.value();
        }
        order.add("recv:" + record.submission().id());
        MemorySegment completion = output.reinterpret(NativeLayouts.COMPLETION_LAYOUT.byteSize());
        completion.set(JAVA_INT, NativeLayouts.COMPLETION_KIND_OFFSET, record.kind());
        completion.set(JAVA_LONG, NativeLayouts.COMPLETION_ID_OFFSET, record.submission().id());
        completion.set(ADDRESS, NativeLayouts.COMPLETION_CONTEXT_OFFSET,
            MemorySegment.ofAddress(record.submission().context()));
        if (record.kind() == CompletionKind.REQUEST.value()) {
            completion.set(JAVA_INT, NativeLayouts.COMPLETION_REQUEST_RESULT_OFFSET, record.result());
        } else {
            completion.set(JAVA_INT, NativeLayouts.COMPLETION_SEND_RESULT_OFFSET, record.result());
            completion.set(JAVA_INT, NativeLayouts.COMPLETION_SEND_ERRNO_OFFSET, record.errno());
        }
        if (!omitRidEcho && record.submission().rid() != null)
            MemorySegment.copy(MemorySegment.ofArray(record.submission().rid()), 0,
                completion, NativeLayouts.COMPLETION_PEER_RID_OFFSET,
                NativeLayouts.ROUTING_ID_LAYOUT.byteSize());
        return RecvResult.OK.value();
    }

    private int pollerAdd(MemorySegment poller, MemorySegment socket, MemorySegment slot,
                          short events) throws Throwable {
        int call = pollerAddCalls.incrementAndGet();
        int result = (int) corePollerAdd.invokeExact(poller, socket, slot, events);
        if (call == 1 && result == 0 && afterFirstAdd != null)
            afterFirstAdd.run();
        return result;
    }

    private int pollerDestroy(MemorySegment holder) throws Throwable {
        pollerDestroyCalls.incrementAndGet();
        if (pollerDestroyBusy.getAndUpdate(count -> Math.max(0, count - 1)) > 0) {
            int busy = CloseResult.BUSY.value();
            errno(NativeErrno.EBUSY);
            return busy;
        }
        return (int) corePollerDestroy.invokeExact(holder);
    }

    private int pollerWait(MemorySegment poller, MemorySegment events,
                           int count, long timeout, MemorySegment errorOut)
            throws Throwable {
        if (pollerWaitCalls.incrementAndGet() == 1)
            firstWaitErrorOut.set(errorOut.address());
        else
            overlappingWaitErrorOut.set(errorOut.address());
        int result = (int) corePollerWait.invokeExact(poller, events, count, timeout, errorOut);
        if (afterWait != null && result > 0)
            afterWait.run();
        return result;
    }

    private int ctxTerm(MemorySegment ctx) throws Throwable {
        int call = ctxTermCalls.incrementAndGet();
        if (ctxTermDelayMs > 0)
            Thread.sleep(ctxTermDelayMs);
        if (ctxTermForwardFirstOnly && call > 1)
            return CloseResult.OK.value();
        if (ctxTermInterrupted.getAndUpdate(count -> Math.max(0, count - 1)) > 0) {
            errno(NativeErrno.EINTR);
            return CloseResult.INTERNAL_ERROR.value();
        }
        return (int) coreCtxTerm.invokeExact(ctx);
    }

    int closedRecords() {
        return closedRecords;
    }

    private void closeRecord(MemorySegment completion) {
        closedRecords++;
    }

    void writable(Submission submission, int sendResult, int errno) {
        completions.add(new Record(CompletionKind.WRITABLE.value(), submission,
            sendResult, errno));
    }

    void requestResult(Submission submission, RequestResult result) {
        completions.add(new Record(CompletionKind.REQUEST.value(), submission, result.value(), 0));
    }

    void verifySubmissions() {
        assertFalse(unexpectedSubmit, "every native submission must have a scripted outcome");
        assertFalse(admissionInterrupted);
        assertTrue(attempts.isEmpty(), "all scripted submissions must run");
    }

    void verify(int expectedClosedRecords) {
        verifySubmissions();
        assertTrue(completions.isEmpty(), "all queued completions must be drained");
        assertEquals(expectedClosedRecords, closedRecords);
    }

    static int drain(CompletionOwner owner) {
        return owner.drain();
    }

    static CompletionOwner claim(NativeSocketBase socket) {
        CompletionOwner owner = socket.runtime().completionOwner();
        owner.transferToPublic();
        return owner;
    }

    static void nextContext(CompletionOwner owner, long token) throws ReflectiveOperationException {
        ((java.util.concurrent.atomic.AtomicLong) field(owner, "nextContext")).set(token);
    }

    static int occupiedBuckets(CompletionOwner owner) throws ReflectiveOperationException {
        var buckets = (java.util.concurrent.atomic.AtomicReferenceArray<?>)
            field(field(owner, "pending"), "buckets");
        int count = 0;
        for (int i = 0; i < buckets.length(); i++)
            if (buckets.get(i) != null)
                count++;
        return count;
    }

    // Inspect only while the submitter or consumer is stopped at a barrier.
    static List<Object> entries(CompletionOwner owner) throws ReflectiveOperationException {
        Object registry = field(owner, "pending");
        var buckets = (java.util.concurrent.atomic.AtomicReferenceArray<?>) field(registry, "buckets");
        List<Object> entries = new ArrayList<>();
        for (int i = 0; i < buckets.length(); i++) {
            for (var p = (CompletionOwner.Bucket) buckets.get(i); p != null; p = p.next()) {
                Object entry = p.entry();
                if (entry != null)
                    entries.add(entry);
            }
        }
        return entries;
    }

    static Object field(Object target, String name) throws ReflectiveOperationException {
        var field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    static Throwable failure(CompletableFuture<?> future) throws Exception {
        ExecutionException exception = assertThrows(ExecutionException.class,
            () -> future.get(TestSupport.DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS));
        return exception.getCause();
    }

    static void runProbe(Class<?> probe) throws Exception {
        Path java = Path.of(System.getProperty("java.home"), "bin", "java");
        Process process = new ProcessBuilder(java.toString(),
            "--enable-native-access=ALL-UNNAMED", "-cp", System.getProperty("java.class.path"),
            probe.getName()).start();
        CompletableFuture<byte[]> stdout = CompletableFuture.supplyAsync(() -> readOutput(process.getInputStream()));
        CompletableFuture<byte[]> stderr = CompletableFuture.supplyAsync(() -> readOutput(process.getErrorStream()));
        long started = System.nanoTime();
        boolean timedOut = false;
        try {
            timedOut = !process.waitFor(20, TimeUnit.SECONDS);
            if (timedOut) {
                process.destroyForcibly();
                process.waitFor(TestSupport.DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            }
            String out = outputTail(awaitOutput(stdout));
            String err = outputTail(awaitOutput(stderr));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            String diagnostic = "completion probe failed: exitCode="
                + (process.isAlive() ? "unavailable" : process.exitValue())
                + ", timedOut=" + timedOut + ", elapsed=" + elapsedMs + " ms"
                + "\nstdout (tail):\n" + out + "\nstderr (tail):\n" + err;
            assertFalse(timedOut, diagnostic);
            assertEquals(0, process.exitValue(), diagnostic);
        } finally {
            process.destroyForcibly();
            process.waitFor(TestSupport.DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }
    }

    private static byte[] readOutput(java.io.InputStream stream) {
        try (stream) {
            return stream.readAllBytes();
        } catch (java.io.IOException failure) {
            return ("<failed to read subprocess output: " + failure + ">").getBytes(StandardCharsets.UTF_8);
        }
    }

    // A child that survives destroyForcibly keeps its streams open; bound the read with the same test timeout.
    private static byte[] awaitOutput(CompletableFuture<byte[]> output) throws InterruptedException {
        try {
            return output.get(TestSupport.DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException unavailable) {
            return "<output unavailable>".getBytes(StandardCharsets.UTF_8);
        }
    }

    private static String outputTail(byte[] output) {
        int start = Math.max(0, output.length - PROBE_OUTPUT_TAIL_LIMIT);
        String tail = new String(output, start, output.length - start, StandardCharsets.UTF_8);
        return start == 0 ? tail : "<truncated; showing final " + PROBE_OUTPUT_TAIL_LIMIT + " bytes>\n" + tail;
    }
}
