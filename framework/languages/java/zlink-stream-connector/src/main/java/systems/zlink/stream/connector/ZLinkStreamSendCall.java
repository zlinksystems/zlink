package systems.zlink.stream.connector;

import java.util.Map;
import java.util.concurrent.CompletionStage;

public interface ZLinkStreamSendCall {
    /** Sets the packet name on this call and returns the same call. */
    ZLinkStreamSendCall packetName(String name);

    /** Adds or replaces a metadata entry on this call and returns the same call. */
    ZLinkStreamSendCall metadata(String key, String value);

    /** Replaces the metadata on this call and returns the same call. */
    ZLinkStreamSendCall metadata(Map<String, String> metadata);

    /** Enables compression on this call and returns the same call. */
    ZLinkStreamSendCall compress();

    ZLinkStreamSendCall unreliable(int channel);

    CompletionStage<Void> submit();
}
