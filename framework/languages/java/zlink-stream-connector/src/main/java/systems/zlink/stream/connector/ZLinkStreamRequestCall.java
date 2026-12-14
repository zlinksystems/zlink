package systems.zlink.stream.connector;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletionStage;

public interface ZLinkStreamRequestCall {
    /** Sets the packet name on this call and returns the same call. */
    ZLinkStreamRequestCall packetName(String name);

    /** Adds or replaces a metadata entry on this call and returns the same call. */
    ZLinkStreamRequestCall metadata(String key, String value);

    /** Replaces the metadata on this call and returns the same call. */
    ZLinkStreamRequestCall metadata(Map<String, String> metadata);

    /** Enables compression on this call and returns the same call. */
    ZLinkStreamRequestCall compress();

    /** Sets the timeout on this call and returns the same call. */
    ZLinkStreamRequestCall timeout(Duration timeout);

    CompletionStage<ZLinkStreamEncodedPayload> submit();

    <TReply> CompletionStage<TReply> submit(Class<TReply> replyType);
}
