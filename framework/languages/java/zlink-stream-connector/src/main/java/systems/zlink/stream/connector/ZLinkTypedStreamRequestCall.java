package systems.zlink.stream.connector;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletionStage;

public interface ZLinkTypedStreamRequestCall {
    /** Sets the packet name on this call and returns the same call. */
    ZLinkTypedStreamRequestCall packetName(String name);

    /** Adds or replaces a metadata entry on this call and returns the same call. */
    ZLinkTypedStreamRequestCall metadata(String key, String value);

    /** Replaces the metadata on this call and returns the same call. */
    ZLinkTypedStreamRequestCall metadata(Map<String, String> metadata);

    /** Sets the timeout on this call and returns the same call. */
    ZLinkTypedStreamRequestCall timeout(Duration timeout);

    /** Enables compression on this call and returns the same call. */
    ZLinkTypedStreamRequestCall compress();

    <TReply> CompletionStage<TReply> submit(Class<TReply> replyType);
}
