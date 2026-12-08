package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.streams.ZLinkSessionClient;
import systems.zlink.framework.streams.ZLinkStreamCodec;

/** Framework error model §3: a closed Message is rejected before a Stream session call is made. */
final class ZLinkStreamSessionClosedMessageTest {
    @Test
    void sendAndReplyRejectClosedMessagesBeforeCreatingCalls() {
        ZLinkSessionClient client =
                new ZLinkStreamSessionClient(
                        null, new ZLinkJsonMessageSerializer(), ZLinkStreamCodec.RAW, null, null);
        Message closed = Message.from("payload");
        closed.close();
        assertThrows(IllegalStateException.class, () -> client.send(closed));
        assertThrows(IllegalStateException.class, () -> client.reply(closed));
    }
}
