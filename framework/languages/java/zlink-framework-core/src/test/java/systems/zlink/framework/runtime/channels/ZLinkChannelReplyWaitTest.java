package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;

import java.util.List;

/** The forced stop ends the reply wait while the receive owner may still be submitting it. */
final class ZLinkChannelReplyWaitTest {
    @Test
    void lateRetryDoesNotKeepTheReplyWaitTheForcedStopEnded() {
        try (var fixture = new ZLinkClientServerReplyQueueFixture()) {
            var client = fixture.client("client");
            client.blocked = true;
            fixture.submit(client, "first");
            fixture.submit(client, "second");

            // The forced stop runs between the owner's submit and its result.
            fixture.router.duringSubmit =
                    () -> ZLinkClientServerReplyQueueTest.onAnotherThread(fixture.queue::abandon);
            fixture.pass();

            assertFalse(fixture.queue.hasWaiting());
            assertEquals(
                    List.of("first:shutdown:drop", "second:shutdown:drop"), fixture.outcomes());
            assertEquals(0L, fixture.jobs.jobMemoryBytes());
            assertEquals(0, fixture.openMessages());
        }
    }
}
