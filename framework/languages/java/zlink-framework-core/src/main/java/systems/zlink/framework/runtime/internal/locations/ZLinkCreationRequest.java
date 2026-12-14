package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Validates the stored request before a target executes an Actor or User Spot factory. */
public final class ZLinkCreationRequest {
    static final String RECORD_REFERENCE = "record-v1";

    private ZLinkCreationRequest() {}

    public static CompletionStage<Optional<byte[]>> read(
            ZLinkLocationRepository repository,
            ZLinkPendingObjectCreation pending,
            ZLinkStoreCancellation cancellation) {
        if (!RECORD_REFERENCE.equals(pending.requestContentReference())) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return ZLinkHandlerStages.fromStageSupplier(
                        () -> repository.readCreationRequest(pending.reservationId(), cancellation))
                .thenApply(
                        content ->
                                content.filter(
                                        bytes ->
                                                bytes.length == pending.requestEncodedSize()
                                                        && MessageDigest.isEqual(
                                                                sha256(bytes),
                                                                pending.requestSha256())));
    }

    static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }
}
