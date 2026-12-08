package systems.zlink.framework.runtime.internal.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Records calls at the transport and activation boundaries without inspecting runtime state. */
public final class SpotTerminalProbe
        implements SpotTransportAddressResolver, ZLinkInstanceSpotCallRuntime {
    public final SpotTransportAddress address =
            new SpotTransportAddress(
                    "router", RoutingId.from("owner"), "spot", 1L, ZLinkSpotKind.INSTANCE);
    public final RuntimeException terminal;
    private final boolean missing;
    public int resolves;
    public int invalidations;

    /** Completes after the resolver invalidation runs, so tests observe it. */
    public final CompletableFuture<Void> invalidated = new CompletableFuture<>();

    public int activations;
    public int coordinatorCalls;
    public int submissions;
    public java.util.function.Function<ZLinkFrameworkMultipartView, CompletionStage<Void>>
            readySend;

    /** Physical request under an operation the caller already registered; it adds no entry. */
    public interface ReadyRequest {
        CompletionStage<List<Message>> apply(
                Message payload,
                ZLinkServiceOperationRegistry operations,
                ZLinkServiceOperationRegistry.Operation<?> operation);
    }

    public ReadyRequest readyRequest;
    public final java.util.ArrayList<UUID> operationIds = new java.util.ArrayList<>();

    public SpotTerminalProbe(RuntimeException terminal, boolean missing) {
        this.terminal = terminal;
        this.missing = missing;
    }

    @Override
    public CompletionStage<Optional<SpotTransportAddress>> resolve(String spotId) {
        resolves++;
        return CompletableFuture.completedFuture(missing ? Optional.empty() : Optional.of(address));
    }

    @Override
    public void invalidate(String spotId) {
        invalidations++;
        invalidated.complete(null);
    }

    @Override
    public long activationDeadline(String meshName) {
        return 0;
    }

    @Override
    public CompletionStage<Void> send(
            String spotId,
            String stableType,
            String meshName,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            String contentType,
            Map<String, String> metadata,
            long deadline,
            SpotTransportAddress readyRoute) {
        if (readyRoute != null) return java.util.Objects.requireNonNull(readySend).apply(payload);
        coordinatorCalls++;
        if (!missing) return java.util.Objects.requireNonNull(readySend).apply(payload);
        activations++;
        payload.close();
        return CompletableFuture.failedFuture(terminal);
    }

    @Override
    public <T> CompletionStage<T> request(
            String spotId,
            String stableType,
            String meshName,
            Message payload,
            Optional<String> packetName,
            String contentType,
            Map<String, String> metadata,
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<T> operation,
            java.util.function.Function<List<Message>, T> replyDecoder,
            SpotTransportAddress readyRoute,
            SpotTransportAddressResolver resolver,
            CompletableFuture<Void> requestAdmission) {
        if (requestAdmission != null) requestAdmission.complete(null);
        CompletionStage<List<Message>> submitted;
        if (readyRoute == null) coordinatorCalls++;
        if (readyRoute != null || !missing) {
            submitted =
                    java.util.Objects.requireNonNull(readyRequest)
                            .apply(payload, operationOwner, operation);
        } else {
            activations++;
            payload.close();
            submitted = CompletableFuture.failedFuture(terminal);
        }
        return resolver.observeTerminal(spotId, submitted).thenApply(replyDecoder);
    }
}
