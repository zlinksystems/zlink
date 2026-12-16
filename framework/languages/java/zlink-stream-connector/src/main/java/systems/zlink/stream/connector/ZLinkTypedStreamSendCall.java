package systems.zlink.stream.connector;

import java.util.Map;
import java.util.concurrent.CompletionStage;

public interface ZLinkTypedStreamSendCall {
    /** Sets the packet name on this call and returns the same call. */
    ZLinkTypedStreamSendCall packetName(String name);

    /** Adds or replaces a metadata entry on this call and returns the same call. */
    ZLinkTypedStreamSendCall metadata(String key, String value);

    /** Replaces the metadata on this call and returns the same call. */
    ZLinkTypedStreamSendCall metadata(Map<String, String> metadata);

    /** Enables compression on this call and returns the same call. */
    ZLinkTypedStreamSendCall compress();

    ZLinkTypedStreamSendCall unreliable(int channel);

    CompletionStage<Void> submit();
}
