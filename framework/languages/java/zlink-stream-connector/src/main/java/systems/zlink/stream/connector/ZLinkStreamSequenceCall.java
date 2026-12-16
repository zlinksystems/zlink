package systems.zlink.stream.connector;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.function.Predicate;

public interface ZLinkStreamSequenceCall {
    /** Adds an expectation to this call and returns the same call. */
    ZLinkStreamSequenceCall expect(
            Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> predicate);

    /** Adds an expectation to this call and returns the same call. */
    <TPayload> ZLinkStreamSequenceCall expect(
            Class<TPayload> payloadType, Predicate<ZLinkStreamMessage<TPayload>> predicate);

    /** Sets the timeout on this call and returns the same call. */
    ZLinkStreamSequenceCall timeout(Duration timeout);

    CompletionStage<List<ZLinkStreamMessage<ZLinkStreamEncodedPayload>>> submit();

    <TPayload> CompletionStage<List<ZLinkStreamMessage<TPayload>>> submit(
            Class<TPayload> payloadType);
}
