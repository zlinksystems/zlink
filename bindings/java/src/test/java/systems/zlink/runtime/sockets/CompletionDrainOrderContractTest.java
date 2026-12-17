/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.*;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.*;
import systems.zlink.runtime.nativeapi.NativeErrno;

class CompletionDrainOrderContractTest {
    @Test
    void writableSendAndRequestResubmitOnlyAfterNoData() throws Exception {
        CompletionNativeFixture.runProbe(getClass());
    }

    public static void main(String[] args) throws Throwable {
        CompletionNativeFixture core = new CompletionNativeFixture();
        try (Context context = Zlink.createContext();
             DealerSocket dealer = context.createDealerSocket()) {
            CompletionOwner owner = CompletionNativeFixture.claim((NativeSocketBase) dealer);
            for (boolean request : new boolean[] {false, true}) {
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 21));
                var waiter = request
                    ? dealer.request().message(Message.from("retry")).timeout(Duration.ofSeconds(2)).submit().reply().toCompletableFuture()
                    : dealer.send().message(Message.from("retry")).submit().admitted().toCompletableFuture();
                var writable = core.submissions.getLast();
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, 22));
                var second = dealer.request().message(Message.from("queued")).timeout(Duration.ofSeconds(2)).submit().reply().toCompletableFuture();
                core.writable(writable, 0, 0);
                core.requestResult(core.submissions.getLast(), RequestResult.TIMED_OUT);
                core.attempts.add(new CompletionNativeFixture.Attempt(SubmitResult.OK, 0, request ? 23 : 0));
                core.order.clear();
                var completionThread = second.handle((ignored, failure) ->
                    Thread.currentThread());
                Thread drainThread = Thread.currentThread();
                assertEquals(2, CompletionNativeFixture.drain(owner));
                assertEquals(List.of("recv:21", "recv:22", "recv:NO_DATA", "submit:" + (request ? 23 : 0)), core.order);
                assertTrue(second.isDone(), "public drain must settle the terminal completion");
                assertEquals(java.util.concurrent.Future.State.FAILED, second.state());
                assertEquals(RequestResult.TIMED_OUT,
                    assertInstanceOf(ZlinkRequestException.class, second.exceptionNow()).getResult());
                assertNotSame(drainThread, completionThread.get(
                    TestSupport.DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS),
                    "public completion strand must run off the drain thread");
                assertEquals(RequestResult.TIMED_OUT,
                    assertInstanceOf(ZlinkRequestException.class, CompletionNativeFixture.failure(second)).getResult());
                if (request) {
                    assertFalse(waiter.isDone());
                    core.requestResult(core.submissions.getLast(), RequestResult.OK);
                    assertEquals(1, CompletionNativeFixture.drain(owner));
                }
                assertTrue(waiter.isDone());
                waiter.get(TestSupport.DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            }
            core.attempts.add(new CompletionNativeFixture.Attempt(
                SubmitResult.BACKPRESSURED, NativeErrno.EAGAIN, 31));
            var abandoned = dealer.send().message(Message.from("abandoned"))
                .submit().admitted().toCompletableFuture();
            var abandonedToken = core.submissions.getLast();
            assertTrue(abandoned.cancel(false));
            core.writable(abandonedToken, 0, 0);
            int submissionsBeforeDrain = core.submissions.size();
            assertEquals(1, CompletionNativeFixture.drain(owner));
            assertEquals(submissionsBeforeDrain, core.submissions.size(),
                "a cancelled staged send must not be resubmitted");
            core.verify(6);
        }
    }
}
