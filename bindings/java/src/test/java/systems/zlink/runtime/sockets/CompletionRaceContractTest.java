/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.*;
import systems.zlink.contracts.errors.*;
import systems.zlink.contracts.eventing.*;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.*;
import systems.zlink.runtime.nativeapi.InternalAccess;
import systems.zlink.runtime.nativeapi.NativeErrno;

class CompletionRaceContractTest {
    private static final int MS = TestSupport.DEFAULT_TIMEOUT_MS;
    private static final Duration TIMEOUT = Duration.ofMillis(MS);

    @Test
    void completionPathUsesNoMutex() throws Exception {
        Path root = Path.of("src/main/java/systems/zlink");
        Pattern forbidden = Pattern.compile(
            "\\b(synchronized|lock|Lock|Monitor|ReentrantLock|SemaphoreSlim|Semaphore|Condition|condition"
            + "|ConcurrentHashMap|ReentrantReadWriteLock|ReadWriteLock|StampedLock|notifyAll|tryLock"
            + "|lockInterruptibly|ArrayBlockingQueue|LinkedBlockingQueue|LinkedBlockingDeque"
            + "|SynchronousQueue|CopyOnWrite\\w*|Collections\\.synchronized\\w*|Executors)\\b");
        var violations = new java.util.ArrayList<String>();
        for (String path : List.of("contracts/messaging/Message.java", "contracts/messaging/StreamPacket.java",
                "runtime/sockets/CompletionOwner.java", "runtime/sockets/NativeStreamSocket.java",
                "runtime/sockets/SocketCore.java", "runtime/sockets/NativeSocketBase.java",
                "runtime/sockets/NativeSocketRuntime.java", "runtime/eventing/NativePoller.java",
                "runtime/core/NativeContext.java", "runtime/nativeapi/InternalAccess.java",
                "runtime/nativeapi/RuntimeResources.java")) {
            var match = forbidden.matcher(Files.readString(root.resolve(path)));
            while (match.find())
                violations.add(path + " contains " + match.group());
        }
        assertTrue(violations.isEmpty(), violations::toString);
    }

    @Test
    void cancelledBeforeCapture() throws Exception {
        multipart(0);
    }

    @Test
    void cancelledAfterAdoption() throws Exception {
        multipart(1);
    }

    @Test
    void cancelBeforeHandoffKeepsReply() throws Exception {
        multipart(2);
    }

    @Test
    void deliveredBeforeCancellation() throws Exception {
        multipart(3);
    }

    @Test
    void closeBeforeCommit() throws Exception {
        multipart(4);
    }

    @Test
    void closeBeforeHandoffWithoutRunner() throws Exception {
        multipart(5);
    }

    @Test
    void removeDuringDrainReleasesCompletionOwner() throws Exception {
        multipart(6);
    }

    private static void multipart(int point) throws Exception {
        try (Context ctx = Zlink.createContext();
             RouterSocket peer = ctx.createRouterSocket();
             DealerSocket a = ctx.createDealerSocket();
             DealerSocket b = ctx.createDealerSocket();
             Poller poller = Zlink.createPoller();
             Received received = new Received()) {
            String endpoint = TestSupport.inprocEndpoint("handoff");
            peer.bind(endpoint);
            a.connect(endpoint);
            b.connect(endpoint);
            poller.add(a, 1, PollEventFlags.POLLCOMPLETION);
            poller.add(b, 2, PollEventFlags.POLLCOMPLETION);
            CompletionOwner owner = ((NativeSocketBase) a).runtime().completionOwner();
            var gate = new CompletionBarrier();
            var wrappers = new AtomicReference<List<Message>>();
            var records = new CompletionNativeFixture.RecordCounter() {
                @Override
                public void afterAdoption(List<Message> parts) {
                    wrappers.set(parts);
                    if (point == 1 || point == 4)
                        gate.run();
                }

                @Override
                public void beforeHandoff() {
                    if (point != 1 && point != 4)
                        gate.run();
                }
            };
            owner.observer = records;
            var submitted = a.request().message(Message.from("a")).timeout(TIMEOUT).submit();
            assertEquals(SubmitResult.OK, submitted.result());
            var reply = submitted.reply().toCompletableFuture();
            var calls = new AtomicInteger();
            var callback = reply.handle((value, failure) -> {
                calls.incrementAndGet();
                return Thread.currentThread();
            });
            // The caller cancels before the peer receives the request.
            if (point == 0)
                assertTrue(reply.cancel(false));
            assertTrue(peer.recv(received, RecvFlags.NONE));
            received.reply().message(Message.from("one")).message(Message.from("two")).submit();
            received.close();
            var poll = new FutureTask<>(() -> poller.wait(new PollEvents(1), TIMEOUT));
            Thread waiter = Thread.ofPlatform().start(poll);
            CompletableFuture<List<Message>> other = null;
            try {
                gate.awaitEntry();
                if (point == 1 || point == 2)
                    assertEquals(point == 1, reply.cancel(false));
                if (point == 5) {
                    other = b.request().message(Message.from("b")).timeout(TIMEOUT)
                        .submit().reply().toCompletableFuture();
                    assertTrue(peer.recv(received, RecvFlags.NONE));
                    received.reply().message(Message.from("other")).submit();
                }
                if (point == 6)
                    assertTrue(poller.remove(a));
                else if (point >= 4)
                    a.close();
            } finally {
                gate.release();
            }
            assertEquals(1, poll.get(MS, TimeUnit.MILLISECONDS));
            assertEquals(1, records.count());
            if (point == 6) {
                try (Message request = Message.from("ownerless")) {
                    var failure = assertThrows(ZlinkSubmitException.class,
                        () -> a.request().message(request).timeout(TIMEOUT).submit());
                    assertEquals(SubmitResult.INVALID_STATE, failure.getResult());
                }
                try (Poller next = Zlink.createPoller()) {
                    next.add(a, 3, PollEventFlags.POLLCOMPLETION);
                }
            }
            if (other != null) {
                var ready = new PollEvents(2);
                int count = poller.wait(ready, TIMEOUT);
                assertEquals(1, java.util.stream.IntStream.range(0, count)
                    .filter(i -> ready.slot(i) == 2 && ready.hasEvent(i, PollEventFlags.POLLCOMPLETION))
                    .count());
                checkReply(other, "other");
            }
            Thread completedBy = callback.get(MS, TimeUnit.MILLISECONDS);
            assertEquals(1, calls.get());
            if (point == 4) {
                var closed = new PollEvents(2);
                assertEquals(1, poller.wait(closed, TIMEOUT));
                assertEquals(1, closed.slot(0));
                assertTrue(closed.hasEvent(0, PollEventFlags.POLLERR));
                assertEquals(0, poller.wait(closed, Duration.ZERO));
                assertEquals(RequestResult.TERMINATED, assertInstanceOf(ZlinkRequestException.class,
                    CompletionNativeFixture.failure(reply)).getResult());
            } else if (point < 2) {
                assertTrue(reply.isCancelled());
            } else {
                checkReply(reply, "one", "two");
                assertFalse(reply.cancel(false));
                assertNotSame(waiter, completedBy);
            }
            TestSupport.awaitCondition(() -> wrappers.get().stream().allMatch(m -> m.size() == 0));
            assertEquals(2, wrappers.get().size());
        }
    }

    private static void checkReply(CompletableFuture<List<Message>> reply, String... expected)
            throws Exception {
        List<Message> parts = reply.get(MS, TimeUnit.MILLISECONDS);
        try {
            assertEquals(List.of(expected), parts.stream().map(Message::toUtf8String).toList());
        } finally {
            Message.closeAll(parts);
        }
    }

    @Test
    void cancelDuringRetry() throws Exception {
        CompletionNativeFixture.runProbe(Retry.class);
    }

    @Test
    void withdrawBeforeAdmission() throws Exception {
        CompletionNativeFixture.runProbe(Withdrawal.class);
    }

    static class Withdrawal {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                long id = 30;
                for (boolean cancelReply : List.of(false, true)) {
                    for (var result : List.of(SubmitResult.INVALID_STATE, SubmitResult.OK,
                            SubmitResult.BACKPRESSURED, SubmitResult.NOT_FOUND)) {
                        core.armAdmissionGate();
                        core.attempts.add(new CompletionNativeFixture.Attempt(
                            SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, ++id));
                        var request = socket.request().message(Message.from("request"))
                            .timeout(TIMEOUT).submit();
                        var admission = request.admitted().toCompletableFuture();
                        var reply = request.reply().toCompletableFuture();
                        var selected = cancelReply ? reply : admission;
                        var first = core.submissions.getLast();
                        if (result == SubmitResult.INVALID_STATE) {
                            assertTrue(selected.cancel(false));
                            assertNull(owner.pending.find(first.context()));
                            core.writable(first, 0, 0);
                            CompletionNativeFixture.drain(owner);
                        } else {
                            core.writable(first, 0, 0);
                            int errno = switch (result) {
                                case OK -> 0;
                                case BACKPRESSURED -> NativeErrno.EAGAIN;
                                default -> NativeErrno.ENOENT;
                            };
                            core.attempts.add(new CompletionNativeFixture.Attempt(result, errno,
                                result == SubmitResult.NOT_FOUND ? 0 : ++id, true));
                            duringRetry(core, owner, () -> assertTrue(selected.cancel(false)));
                            if (result == SubmitResult.BACKPRESSURED) {
                                core.writable(core.submissions.getLast(), 0, 0);
                                CompletionNativeFixture.drain(owner);
                            }
                        }
                        if (result == SubmitResult.NOT_FOUND) {
                            for (var stage : List.of(admission, reply))
                                assertEquals(result, assertInstanceOf(ZlinkSubmitException.class,
                                    CompletionNativeFixture.failure(stage)).getResult());
                        } else {
                            if (result == SubmitResult.OK)
                                admission.get(MS, TimeUnit.MILLISECONDS);
                            else
                                assertTrue(admission.isCancelled());
                            assertTrue(reply.isCancelled());
                        }
                        core.verifySubmissions();
                    }
                }
                core.attempts.add(new CompletionNativeFixture.Attempt(
                    SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, ++id));
                var send = socket.send().message(Message.from("stop")).submit()
                    .admitted().toCompletableFuture();
                assertTrue(send.cancel(false));
                core.writable(core.submissions.getLast(), 0, 0);
                CompletionNativeFixture.drain(owner);
                assertTrue(send.isCancelled());
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 0));
                socket.send().message(Message.from("next")).submit().admitted()
                    .toCompletableFuture().get(MS, TimeUnit.MILLISECONDS);
                core.verify(11);
            }
        }
    }

    // Runs the action while the scripted retry is held inside its native call.
    private static void duringRetry(CompletionNativeFixture core, CompletionOwner owner, Runnable action)
            throws Exception {
        var drain = new FutureTask<Integer>(() -> CompletionNativeFixture.drain(owner));
        Thread.ofPlatform().start(drain);
        try {
            assertTrue(core.admissionEntered.await(MS, TimeUnit.MILLISECONDS));
            action.run();
        } finally {
            core.releaseAdmission.countDown();
        }
        drain.get(MS, TimeUnit.MILLISECONDS);
    }

    @Test
    void cancelAfterAcceptedSend() throws Exception {
        CompletionNativeFixture.runProbe(LateCancel.class, "-Dstage=send");
    }

    @Test
    void cancelAfterAcceptedRequest() throws Exception {
        CompletionNativeFixture.runProbe(LateCancel.class, "-Dstage=admitted");
    }

    @Test
    void cancelAfterCapturedReply() throws Exception {
        CompletionNativeFixture.runProbe(LateCancel.class, "-Dstage=reply");
    }

    // The application cancels a stage whose outcome is fixed but not visible yet.
    static class LateCancel {
        public static void main(String[] args) throws Throwable {
            String stage = System.getProperty("stage");
            var core = new CompletionNativeFixture();
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                core.attempts.add(new CompletionNativeFixture.Attempt(
                    SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 81));
                CompletableFuture<?> selected;
                CompletableFuture<List<Message>> reply = null;
                if (stage.equals("send")) {
                    selected = socket.send().message(Message.from("late")).submit()
                        .admitted().toCompletableFuture();
                } else {
                    var request = socket.request().message(Message.from("late")).timeout(TIMEOUT).submit();
                    reply = request.reply().toCompletableFuture();
                    selected = stage.equals("reply") ? reply : request.admitted().toCompletableFuture();
                }
                core.writable(core.submissions.getLast(), 0, 0);
                core.attempts.add(new CompletionNativeFixture.Attempt(
                    SubmitResult.OK, 0, reply == null ? 0 : 82));
                if (stage.equals("reply")) {
                    CompletionNativeFixture.drain(owner);
                    core.requestResult(core.submissions.getLast(), RequestResult.OK);
                }
                var callback = selected.handle((value, failure) -> Thread.currentThread());
                var gate = new CompletionBarrier();
                owner.observer = new CompletionOwner.Observer() {
                    @Override
                    public void beforeHandoff() {
                        gate.run();
                    }
                };
                var drain = new FutureTask<Integer>(() -> CompletionNativeFixture.drain(owner));
                Thread poller = Thread.ofPlatform().start(drain);
                try {
                    gate.awaitEntry();
                    assertFalse(selected.cancel(false), "Core already fixed the outcome");
                } finally {
                    gate.release();
                }
                assertEquals(1, drain.get(MS, TimeUnit.MILLISECONDS));
                selected.get(MS, TimeUnit.MILLISECONDS);
                assertFalse(selected.isCancelled());
                Thread runner = callback.get(MS, TimeUnit.MILLISECONDS);
                assertNotSame(poller, runner);
                assertNotSame(Thread.currentThread(), runner);
                if (stage.equals("admitted")) {
                    assertFalse(reply.isDone(), "only the peer's answer may end the reply");
                    core.requestResult(core.submissions.getLast(), RequestResult.OK);
                    CompletionNativeFixture.drain(owner);
                }
                if (reply != null)
                    checkReply(reply);
                core.verify(reply == null ? 1 : 2);
            }
        }
    }

    @Test
    void cancelDuringHandoffKeepsOtherOutcomes() throws Exception {
        CompletionNativeFixture.runProbe(HandoffOutcomes.class);
    }

    static class HandoffOutcomes {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                for (var result : List.of(SubmitResult.BACKPRESSURED, SubmitResult.NOT_FOUND, SubmitResult.OK)) {
                    core.armAdmissionGate();
                    core.attempts.add(new CompletionNativeFixture.Attempt(
                        SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 91));
                    var request = socket.request().message(Message.from("request")).timeout(TIMEOUT).submit();
                    var admission = request.admitted().toCompletableFuture();
                    var reply = request.reply().toCompletableFuture();
                    var late = new java.util.ArrayList<Boolean>();
                    owner.observer = new CompletionOwner.Observer() {
                        @Override
                        public void beforeHandoff() {
                            // An accepted request still lets the application stop waiting for the reply.
                            if (result != SubmitResult.OK)
                                late.add(admission.cancel(false));
                            late.add(reply.cancel(false));
                        }
                    };
                    core.writable(core.submissions.getLast(), 0, 0);
                    core.attempts.add(new CompletionNativeFixture.Attempt(result, switch (result) {
                        case OK -> 0;
                        case BACKPRESSURED -> NativeErrno.EAGAIN;
                        default -> NativeErrno.ENOENT;
                    }, result == SubmitResult.NOT_FOUND ? 0 : 92, true));
                    duringRetry(core, owner, () -> {
                        if (result == SubmitResult.BACKPRESSURED)
                            assertTrue(admission.cancel(false));
                    });
                    switch (result) {
                        case BACKPRESSURED -> {
                            assertEquals(List.of(true, true), late);
                            assertTrue(admission.isCancelled());
                            assertTrue(reply.isCancelled());
                        }
                        case NOT_FOUND -> {
                            assertEquals(List.of(false, false), late);
                            for (var stage : List.of(admission, reply))
                                assertEquals(result, assertInstanceOf(ZlinkSubmitException.class,
                                    CompletionNativeFixture.failure(stage)).getResult());
                        }
                        default -> {
                            assertEquals(List.of(true), late);
                            admission.get(MS, TimeUnit.MILLISECONDS);
                            assertTrue(reply.isCancelled());
                        }
                    }
                }
                core.verify(3);
            }
        }
    }

    @Test
    void cancelAfterClosedRetryKeepsTermination() throws Exception {
        CompletionNativeFixture.runProbe(ClosedHandoff.class);
    }

    static class ClosedHandoff {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                core.attempts.add(new CompletionNativeFixture.Attempt(
                    SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 95));
                var request = socket.request().message(Message.from("request")).timeout(TIMEOUT).submit();
                var admission = request.admitted().toCompletableFuture();
                var reply = request.reply().toCompletableFuture();
                var late = new java.util.ArrayList<Boolean>();
                owner.observer = new CompletionOwner.Observer() {
                    @Override
                    public void beforeHandoff() {
                        late.add(reply.cancel(false));
                    }
                };
                core.writable(core.submissions.getLast(), 0, 0);
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 96, true));
                duringRetry(core, owner, owner::shutdown);
                assertEquals(List.of(false, false), late, "admission and reply are handed off in turn");
                admission.get(MS, TimeUnit.MILLISECONDS);
                assertEquals(RequestResult.TERMINATED, assertInstanceOf(ZlinkRequestException.class,
                    CompletionNativeFixture.failure(reply)).getResult());
                core.verify(1);
            }
        }
    }

    @Test
    void failedAdmissionKeepsReply() throws Exception {
        CompletionNativeFixture.runProbe(FailedAdmission.class);
    }

    static class FailedAdmission {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                for (boolean timeout : List.of(false, true)) {
                    core.attempts.add(new CompletionNativeFixture.Attempt(
                        SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 41));
                    var request = socket.request().message(Message.from("request")).timeout(TIMEOUT).submit();
                    var admission = request.admitted().toCompletableFuture();
                    var reply = request.reply().toCompletableFuture();
                    if (timeout)
                        admission.orTimeout(1, TimeUnit.MILLISECONDS);
                    else
                        assertTrue(admission.completeExceptionally(new TimeoutException()));
                    assertInstanceOf(TimeoutException.class, CompletionNativeFixture.failure(admission));
                    core.writable(core.submissions.getLast(), 0, 0);
                    core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 42));
                    CompletionNativeFixture.drain(owner);
                    assertFalse(reply.isDone(), "only the peer's answer may end the reply");
                    core.requestResult(core.submissions.getLast(), RequestResult.OK);
                    CompletionNativeFixture.drain(owner);
                    checkReply(reply);
                    assertInstanceOf(TimeoutException.class, CompletionNativeFixture.failure(admission));
                }
                core.verify(4);
            }
        }
    }

    @Test
    void closeAfterCancelledRetry() throws Exception {
        CompletionNativeFixture.runProbe(ClosedRetry.class);
    }

    static class ClosedRetry {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            for (boolean cancelReply : List.of(false, true)) {
                try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                    var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                    core.armAdmissionGate();
                    core.attempts.add(new CompletionNativeFixture.Attempt(
                        SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 51));
                    var request = socket.request().message(Message.from("request")).timeout(TIMEOUT).submit();
                    var admission = request.admitted().toCompletableFuture();
                    var reply = request.reply().toCompletableFuture();
                    core.writable(core.submissions.getLast(), 0, 0);
                    core.attempts.add(new CompletionNativeFixture.Attempt(
                        SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 52, true));
                    duringRetry(core, owner, () -> {
                        assertTrue((cancelReply ? reply : admission).cancel(false));
                        owner.shutdown();
                    });
                    assertTrue(admission.isCancelled(), "admitted, cancelReply=" + cancelReply);
                    assertTrue(reply.isCancelled(), "reply, cancelReply=" + cancelReply);
                }
            }
            core.verify(2);
        }
    }

    @Test
    void cancelReadyRequest() throws Exception {
        CompletionNativeFixture.runProbe(ReadyRequest.class);
    }

    static class ReadyRequest {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                for (boolean cancelReply : List.of(false, true)) {
                    core.attempts.add(new CompletionNativeFixture.Attempt(
                        SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 61));
                    core.attempts.add(new CompletionNativeFixture.Attempt(
                        SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 62));
                    var request = socket.request().message(Message.from("request")).timeout(TIMEOUT).submit();
                    var admission = request.admitted().toCompletableFuture();
                    var reply = request.reply().toCompletableFuture();
                    var send = socket.send().message(Message.from("next")).submit()
                        .admitted().toCompletableFuture();
                    for (var submission : core.submissions)
                        core.writable(submission, 0, 0);
                    // Retries start after the last record, so the request is still READY at the second one.
                    owner.observer = new CompletionNativeFixture.RecordCounter() {
                        @Override
                        public void recordClosed() {
                            super.recordClosed();
                            if (count() == 2)
                                assertTrue((cancelReply ? reply : admission).cancel(false));
                        }
                    };
                    core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 0));
                    core.submissions.clear();
                    CompletionNativeFixture.drain(owner);
                    assertEquals(List.of(false), core.submissions.stream()
                        .map(CompletionNativeFixture.Submission::request).toList(),
                        "only the send may be submitted again");
                    assertTrue(admission.isCancelled());
                    assertTrue(reply.isCancelled());
                    send.get(MS, TimeUnit.MILLISECONDS);
                    core.submissions.clear();
                }
                core.verify(4);
            }
        }
    }

    static class Retry {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                for (var result : List.of(SubmitResult.NOT_FOUND, SubmitResult.OK)) {
                    core.armAdmissionGate();
                    core.attempts.add(new CompletionNativeFixture.Attempt(
                        SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 21));
                    var admission = socket.send().message(Message.from("send"))
                        .submit().admitted().toCompletableFuture();
                    var calls = new AtomicInteger();
                    var callback = admission.handle((value, failure) -> {
                        calls.incrementAndGet();
                        return Thread.currentThread();
                    });
                    core.writable(core.submissions.getLast(), 0, 0);
                    core.attempts.add(new CompletionNativeFixture.Attempt(result,
                        result == SubmitResult.OK ? 0 : NativeErrno.ENOENT, 0, true));
                    var drain = new FutureTask<Integer>(() -> CompletionNativeFixture.drain(owner));
                    Thread poller = Thread.ofPlatform().start(drain);
                    try {
                        assertTrue(core.admissionEntered.await(MS, TimeUnit.MILLISECONDS));
                        assertTrue(admission.cancel(false));
                        assertFalse(admission.isDone());
                    } finally {
                        core.releaseAdmission.countDown();
                    }
                    assertEquals(1, drain.get(MS, TimeUnit.MILLISECONDS));
                    Thread runner = callback.get(MS, TimeUnit.MILLISECONDS);
                    assertEquals(1, calls.get());
                    if (result == SubmitResult.OK)
                        assertNull(admission.get(MS, TimeUnit.MILLISECONDS));
                    else
                        assertEquals(result, assertInstanceOf(ZlinkSubmitException.class,
                            CompletionNativeFixture.failure(admission)).getResult());
                    assertNotSame(poller, runner, result.toString());
                }
                core.verify(2);
            }
        }
    }

    @Test
    void shutdownIsScopedToOneContext() throws Exception {
        CompletionNativeFixture.runProbe(Mixed.class);
    }

    static class Mixed {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture(Set.of("zlink_send"));
            try (Context a = Zlink.createContext(); Context b = Zlink.createContext();
                 DealerSocket first = a.createDealerSocket(); RouterSocket peer = a.createRouterSocket();
                 DealerSocket second = b.createDealerSocket(); RouterSocket healthy = b.createRouterSocket();
                 Poller poller = Zlink.createPoller(); Received received = new Received()) {
                String left = TestSupport.inprocEndpoint("left");
                String right = TestSupport.inprocEndpoint("right");
                peer.bind(left);
                first.connect(left);
                healthy.bind(right);
                second.connect(right);
                poller.add(first, 1, PollEventFlags.POLLCOMPLETION);
                poller.add(second, 2, PollEventFlags.POLLCOMPLETION);
                var reply = first.request().message(Message.from("left")).timeout(TIMEOUT)
                    .submit().reply().toCompletableFuture();
                assertTrue(peer.recv(received, RecvFlags.NONE));
                received.close();
                core.attempts.add(new CompletionNativeFixture.Attempt(
                    SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 71));
                var admission = first.send().message(Message.from("pending"))
                    .submit().admitted().toCompletableFuture();
                assertFalse(admission.isDone());
                var other = second.request().message(Message.from("right")).timeout(TIMEOUT)
                    .submit().reply().toCompletableFuture();
                assertTrue(healthy.recv(received, RecvFlags.NONE));
                a.shutdown();
                var error = assertThrows(ZlinkConfigException.class,
                    () -> poller.wait(new PollEvents(2), TIMEOUT));
                assertEquals(NativeErrno.ETERM, error.getNativeErrno());
                assertTrue(poller.remove(first));
                received.reply().message(Message.from("alive")).submit();
                assertEquals(1, poller.wait(new PollEvents(2), TIMEOUT));
                checkReply(other, "alive");
                assertEquals(SubmitResult.TERMINATED, assertInstanceOf(ZlinkSubmitException.class,
                    CompletionNativeFixture.failure(admission)).getResult());
                assertEquals(RequestResult.TERMINATED, assertInstanceOf(ZlinkRequestException.class,
                    CompletionNativeFixture.failure(reply)).getResult());
                core.verifySubmissions();
                assertEquals(1, core.submissions.size());
            }
        }
    }

    @Test
    void waitProtectsEventConversion() throws Exception {
        CompletionNativeFixture.runProbe(Conversion.class);
    }

    @Test
    void closeReturnsBeforeEventConversion() throws Exception {
        CompletionNativeFixture.runProbe(CloseConversion.class);
    }

    static class CloseConversion {
        public static void main(String[] args) throws Throwable {
            Conversion.verify(false);
        }
    }

    static class Conversion {
        public static void main(String[] args) throws Throwable {
            verify(true);
        }

        static void verify(boolean clear) throws Throwable {
            var core = new CompletionNativeFixture(Set.of("zlink_poller_wait", "zlink_poller_destroy"));
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket();
                 RouterSocket peer = ctx.createRouterSocket(); Received received = new Received();
                 Poller poller = Zlink.createPoller()) {
                String endpoint = TestSupport.inprocEndpoint("conversion");
                peer.bind(endpoint);
                socket.connect(endpoint);
                poller.add(socket, 7, PollEventFlags.POLLCOMPLETION);
                var reply = socket.request().message(Message.from("pending")).timeout(TIMEOUT)
                    .submit().reply().toCompletableFuture();
                assertTrue(peer.recv(received, RecvFlags.NONE));
                received.reply().message(Message.from("done")).submit();
                var gate = new CompletionBarrier();
                core.afterWait = gate;
                var releases = countReleases();
                var events = new PollEvents(1);
                var wait = new FutureTask<>(() -> poller.wait(events, TIMEOUT));
                Thread.ofPlatform().start(wait);
                try {
                    gate.awaitEntry();
                    CompletableFuture.runAsync(clear ? poller::clear : poller::close)
                        .get(MS / 2, TimeUnit.MILLISECONDS);
                    assertEquals(1, core.pollerDestroyCalls.get());
                    assertEquals(0, releases.get());
                    if (clear)
                        assertEquals(0, poller.size());
                    else
                        assertThrows(IllegalStateException.class, poller::size);
                } finally {
                    gate.release();
                }
                assertEquals(1, wait.get(MS, TimeUnit.MILLISECONDS));
                assertEquals(7, events.slot(0));
                assertTrue(events.hasEvent(0, PollEventFlags.POLLCOMPLETION));
                checkReply(reply, "done");
                assertEquals(1, releases.get());
                poller.close();
                assertEquals(1, releases.get());
                assertEquals(clear ? 2 : 1, core.pollerDestroyCalls.get());
            }
        }

        // This JVM only runs the conversion probe. Forward every call to the
        // real socket bridge and count managed releases separately from destroy.
        private static AtomicInteger countReleases() throws ReflectiveOperationException {
            var releases = new AtomicInteger();
            var field = InternalAccess.class.getDeclaredField("socketAccess");
            field.setAccessible(true);
            Object delegate = field.get(null);
            Class<InternalAccess.SocketAccess> type = InternalAccess.SocketAccess.class;
            InternalAccess.register(type.cast(java.lang.reflect.Proxy.newProxyInstance(
                type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
                    if (method.getName().equals("completionReleasePublic"))
                        releases.incrementAndGet();
                    return method.invoke(delegate, args);
                })));
            return releases;
        }
    }

    @Test
    void releaseWakesBlockingCaller() throws Exception {
        releaseWhileWaiting(false);
        releaseWhileWaiting(true);
    }

    private static void releaseWhileWaiting(boolean beforeLink) throws Exception {
        try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket();
             RouterSocket peer = ctx.createRouterSocket(); Received received = new Received();
             Poller poller = Zlink.createPoller()) {
            String endpoint = TestSupport.inprocEndpoint("public-release");
            peer.bind(endpoint);
            socket.connect(endpoint);
            poller.add(socket, 1, PollEventFlags.POLLCOMPLETION);
            var linking = new CompletionBarrier();
            var parking = new CountDownLatch(1);
            var owner = ((NativeSocketBase) socket).runtime().completionOwner();
            owner.observer = new CompletionOwner.Observer() {
                @Override
                public void beforeWaiterLink() {
                    if (beforeLink)
                        linking.run();
                }

                @Override
                public void beforePark() {
                    // Only signal here. A second blocking operation on this
                    // thread could consume the permit intended for park.
                    parking.countDown();
                }
            };
            var call = new FutureTask<>(() -> socket.request().message(Message.from("sync"))
                .timeout(TIMEOUT).submit_sync());
            Thread.ofPlatform().daemon().start(call);
            try {
                assertTrue(peer.recv(received, RecvFlags.NONE));
                if (beforeLink)
                    linking.awaitEntry();
                else
                    assertTrue(parking.await(MS, TimeUnit.MILLISECONDS));
                assertTrue(poller.remove(socket));
            } finally {
                linking.release();
            }
            received.reply().message(Message.from("inline")).submit();
            var reply = call.get(MS, TimeUnit.MILLISECONDS);
            try {
                assertEquals("inline", reply.getFirst().toUtf8String());
            } finally {
                Message.closeAll(reply);
            }
        }
    }

    @Test
    void retireWhileAnotherRequestIsSubmittingThenSeal() throws Exception {
        CompletionNativeFixture.runProbe(RetireAndSeal.class);
    }

    static class RetireAndSeal {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                var replies = new java.util.ArrayList<CompletableFuture<List<Message>>>();
                // Stop a fourth producer inside Core after registration, then
                // retire one request and verify the others survive until shutdown.
                for (int i = 0; i < 3; i++) {
                    core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 10 + i));
                    replies.add(socket.request().message(Message.from("pending")).timeout(TIMEOUT)
                        .submit().reply().toCompletableFuture());
                }
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 13, true));
                var submit = new FutureTask<>(() -> socket.request().message(Message.from("last"))
                    .timeout(TIMEOUT).submit());
                Thread.ofPlatform().start(submit);
                try {
                    assertTrue(core.admissionEntered.await(MS, TimeUnit.MILLISECONDS));
                    assertEquals(4, CompletionNativeFixture.entries(owner).size());
                    core.requestResult(core.submissions.get(1), RequestResult.OK);
                    core.requestResult(core.submissions.get(1), RequestResult.OK);
                    assertEquals(2, CompletionNativeFixture.drain(owner));
                    checkReply(replies.get(1));
                    assertEquals(3, CompletionNativeFixture.entries(owner).size());
                    assertFalse(replies.get(0).isDone());
                    assertFalse(replies.get(2).isDone());
                    socket.close();
                    assertTrue(CompletionNativeFixture.entries(owner).isEmpty());
                    assertFalse(submit.isDone());
                } finally {
                    core.releaseAdmission.countDown();
                }
                var last = submit.get(MS, TimeUnit.MILLISECONDS);
                assertTrue(last.admitted().toCompletableFuture().isDone());
                assertNull(last.admitted().toCompletableFuture().join());
                for (var waiter : List.of(replies.get(0), replies.get(2),
                        last.reply().toCompletableFuture())) {
                    assertEquals(RequestResult.TERMINATED, assertInstanceOf(ZlinkRequestException.class,
                        CompletionNativeFixture.failure(waiter)).getResult());
                }
                core.verify(2);
            }
        }
    }

    @Test
    void staleWritableDoesNotConsumeRearmedToken() throws Exception {
        CompletionNativeFixture.runProbe(Rearm.class);
    }

    static class Rearm {
        public static void main(String[] args) throws Throwable {
            var core = new CompletionNativeFixture();
            try (Context ctx = Zlink.createContext(); DealerSocket socket = ctx.createDealerSocket()) {
                var owner = CompletionNativeFixture.claim((NativeSocketBase) socket);
                for (int i = 0; i < 256; i++) {
                    core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 0));
                    socket.send().message(Message.from("now")).submit();
                }
                assertTrue(CompletionNativeFixture.entries(owner).isEmpty());
                for (long id : List.of(1L, 2L))
                    core.attempts.add(new CompletionNativeFixture.Attempt(
                        SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, id));
                var admission = socket.send().message(Message.from("rearm")).submit()
                    .admitted().toCompletableFuture();
                var first = core.submissions.getLast();
                core.writable(first, 0, 0);
                assertEquals(1, CompletionNativeFixture.drain(owner));
                var second = core.submissions.getLast();
                assertEquals(first.context(), second.context());
                assertNotEquals(first.id(), second.id());
                core.writable(first, 0, 0);
                assertEquals(1, CompletionNativeFixture.drain(owner));
                assertFalse(admission.isDone());
                core.writable(second, 0, 0);
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 0));
                assertEquals(1, CompletionNativeFixture.drain(owner));
                assertNull(admission.get(MS, TimeUnit.MILLISECONDS));
                assertTrue(CompletionNativeFixture.entries(owner).isEmpty());
                core.verify(3);
            }
        }
    }
}
