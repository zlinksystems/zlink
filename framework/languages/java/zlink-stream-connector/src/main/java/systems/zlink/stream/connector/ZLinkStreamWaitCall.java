package systems.zlink.stream.connector;

import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.function.Predicate;

public interface ZLinkStreamWaitCall {
    /** Sets the timeout on this call and returns the same call. */
    ZLinkStreamWaitCall timeout(Duration timeout);

    /** Adds a predicate to this call and returns the same call. */
    ZLinkStreamWaitCall where(Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> predicate);

    /** Adds a predicate to this call and returns the same call. */
    <TPayload> ZLinkStreamWaitCall where(
            Class<TPayload> payloadType, Predicate<ZLinkStreamMessage<TPayload>> predicate);

    CompletionStage<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> submit();

    <TPayload> CompletionStage<ZLinkStreamMessage<TPayload>> submit(Class<TPayload> payloadType);
}
