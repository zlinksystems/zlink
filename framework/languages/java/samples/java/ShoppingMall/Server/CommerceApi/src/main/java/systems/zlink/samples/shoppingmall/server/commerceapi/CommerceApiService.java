package systems.zlink.samples.shoppingmall.server.commerceapi;

import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.spots.ZLinkSpotRequestCall;
import systems.zlink.samples.shoppingmall.server.configuration.SampleNames;
import systems.zlink.samples.shoppingmall.server.configuration.SampleTimings;
import systems.zlink.samples.shoppingmall.server.configuration.SampleTopology;
import systems.zlink.samples.shoppingmall.server.shared.domain.OrderDomain;
import systems.zlink.samples.shoppingmall.server.shared.store.RedisCommerceStore;
import systems.zlink.samples.shoppingmall.shared.contracts.Messages;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

public final class CommerceApiService {
    private final RedisCommerceStore store;
    private final ZLinkRouteClient routes;
    private final SampleTopology topology;

    public CommerceApiService(
            RedisCommerceStore store, ZLinkRouteClient routes, SampleTopology topology) {
        this.store = store;
        this.routes = routes;
        this.topology = topology;
    }

    public CompletionStage<Messages.StartOrderRes> startOrder(Messages.StartOrderReq request) {
        // --8<-- [start:doc-sm-api-start]
        validate(request);
        Messages.CartSeed cart = store.getCart(request.cartId());
        store.validateShippingAddress(request.shippingAddressId());
        store.getPaymentMethod(request.paymentMethodId());
        OrderDomain.IdempotencyMapping mapping =
                store.reserveIdempotency(request.idempotencyKey(), topology.api().instanceName());
        store.saveOrderPaymentMethod(mapping.orderId(), request.paymentMethodId());
        Messages.OrderState existing = store.findProjection(mapping.orderId());
        if (existing != null) {
            return CompletableFuture.completedFuture(
                    new Messages.StartOrderRes(mapping.orderId(), existing.status()));
        }

        Messages.StartOrderWorkflowReq workflowRequest =
                workflowRequest(request, mapping.orderId(), cart);
        return requestWorkflow(
                        mapping.orderId(), workflowRequest, Messages.StartOrderWorkflowRes.class)
                .thenApply(
                        started -> {
                            store.markIdempotencyStarted(request.idempotencyKey());
                            return new Messages.StartOrderRes(
                                    mapping.orderId(), started.state().status());
                        })
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = causeOf(failure);
                            if (cause instanceof ZLinkFrameworkException framework
                                    && framework.kind() == ZLinkFrameworkErrorKind.REJECTED) {
                                OrderDomain.IdempotencyMapping stored =
                                        store.findIdempotency(request.idempotencyKey());
                                Messages.OrderState state =
                                        stored == null
                                                ? null
                                                : store.findProjection(stored.orderId());
                                if (state != null) {
                                    return CompletableFuture.completedFuture(
                                            new Messages.StartOrderRes(
                                                    stored.orderId(), state.status()));
                                }
                            }
                            return CompletableFuture.failedFuture(cause);
                        });
        // --8<-- [end:doc-sm-api-start]
    }

    // --8<-- [start:doc-sm-get-state]
    public CompletionStage<Messages.GetOrderStateRes> getOrder(String orderId) {
        return CompletableFuture.completedFuture(
                new Messages.GetOrderStateRes(store.findProjection(orderId)));
    }

    // --8<-- [end:doc-sm-get-state]

    public void deleteProjection(String orderId) {
        store.deleteProjection(orderId);
    }

    public CompletionStage<Messages.RebuildOrderProjectionRes> rebuildProjection(String orderId) {
        return requestWorkflow(
                orderId,
                new Messages.RebuildOrderProjectionReq(orderId),
                Messages.RebuildOrderProjectionRes.class);
    }

    public CompletionStage<Messages.StartOrderRes> createPendingThenStart(
            Messages.StartOrderReq request) {
        store.reserveIdempotency(request.idempotencyKey(), topology.api().instanceName());
        return startOrder(request);
    }

    public CompletionStage<Messages.ContinueOrderWorkflowRes> prepareInventoryReserved(
            Messages.StartOrderReq request) {
        validate(request);
        OrderDomain.IdempotencyMapping mapping =
                store.reserveIdempotency(request.idempotencyKey(), topology.api().instanceName());
        Messages.CartSeed cart = store.getCart(request.cartId());
        store.saveOrderPaymentMethod(mapping.orderId(), request.paymentMethodId());
        Messages.StartOrderWorkflowReq workflowRequest =
                workflowRequest(request, mapping.orderId(), cart);
        return submitWorkflow(
                mapping.orderId(),
                new Messages.PrepareInventoryReservedCheckpointReq(workflowRequest),
                Messages.ContinueOrderWorkflowRes.class);
    }

    public CompletionStage<Messages.ContinueOrderWorkflowRes> continueOrder(String orderId) {
        return requestWorkflow(
                orderId,
                new Messages.ContinueOrderWorkflowReq(orderId),
                Messages.ContinueOrderWorkflowRes.class);
    }

    public Messages.ServerAssertionRes assertEvidence(Messages.ServerAssertionReq request) {
        List<String> orderIds =
                List.of(
                        request.successfulOrderId(),
                        request.pendingRecoveredOrderId(),
                        request.concurrentOrderId(),
                        request.resumedOrderId(),
                        request.inventoryFailureOrderId(),
                        request.paymentFailureOrderId(),
                        request.scaleOutOrderId());
        OrderDomain.StoreEvidence evidence = store.evidence(orderIds);
        List<String> lines = new ArrayList<>();
        boolean passed = true;
        for (String orderId : orderIds) {
            Messages.OrderState state = store.findProjection(orderId);
            String status = state == null ? "missing" : state.status();
            lines.add(orderId + "=" + status + " events=" + evidence.eventsByOrder().get(orderId));
            if (state == null) {
                passed = false;
            }
        }
        passed &=
                store.findProjection(request.successfulOrderId()) != null
                        && Messages.OrderStatuses.Confirmed.equals(
                                store.findProjection(request.successfulOrderId()).status());
        Messages.OrderState concurrent = store.findProjection(request.concurrentOrderId());
        OrderDomain.IdempotencyMapping concurrentMapping =
                store.findIdempotency("concurrent-order");
        passed &=
                concurrent != null
                        && Messages.OrderStatuses.Confirmed.equals(concurrent.status())
                        && concurrentMapping != null
                        && request.concurrentOrderId().equals(concurrentMapping.orderId())
                        && startedOnce(evidence.eventsByOrder().get(request.concurrentOrderId()));
        passed &= evidence.paymentFailureCount() >= 1;
        passed &= evidence.releasedReservationCount() >= 1;
        OrderDomain.StoreEvidence drain = store.evidence(request.drainOrderIds());
        for (String orderId : request.drainOrderIds()) {
            List<String> events = drain.eventsByOrder().get(orderId);
            passed &= startedOnce(events);
            lines.add(orderId + " started during the drain, events=" + events);
        }
        lines.add("paymentFailures=" + evidence.paymentFailureCount());
        lines.add("releasedReservations=" + evidence.releasedReservationCount());
        lines.add("startedIdempotency=" + evidence.startedIdempotencyCount());
        for (String orderId : orderIds) {
            System.out.println(
                    "shoppingmall-evidence order="
                            + orderId
                            + " events="
                            + evidence.eventsByOrder().get(orderId).size());
        }
        return new Messages.ServerAssertionRes(passed, lines);
    }

    private static boolean startedOnce(List<String> events) {
        return events.stream().filter("OrderStartedEvent"::equals).count() == 1;
    }

    private static Messages.StartOrderWorkflowReq workflowRequest(
            Messages.StartOrderReq request, String orderId, Messages.CartSeed cart) {
        return new Messages.StartOrderWorkflowReq(
                orderId,
                request.cartId(),
                request.shippingAddressId(),
                request.paymentMethodId(),
                request.idempotencyKey(),
                cart.lines(),
                cart.amount(),
                cart.currency());
    }

    /**
     * Requests an order's workflow, and requests once more when the first request ends with
     * Unavailable or ShuttingDown: the chosen node had just finished draining, or the other
     * CommerceApi started the same order first. The second request carries the same message, so the
     * workflow doesn't record the order twice.
     */
    private <T> CompletionStage<T> requestWorkflow(
            String orderId, Object request, Class<T> replyType) {
        return submitWorkflow(orderId, request, replyType)
                .exceptionallyCompose(
                        failure -> {
                            if (!(causeOf(failure) instanceof ZLinkFrameworkException framework)
                                    || (framework.kind() != ZLinkFrameworkErrorKind.UNAVAILABLE
                                            && framework.kind()
                                                    != ZLinkFrameworkErrorKind.SHUTTING_DOWN)) {
                                return CompletableFuture.failedFuture(failure);
                            }
                            System.out.println(
                                    "shoppingmall-order requested-again order="
                                            + orderId
                                            + " request="
                                            + request.getClass().getSimpleName()
                                            + " kind="
                                            + framework.kind());
                            return CompletableFuture.runAsync(
                                            () -> {},
                                            CompletableFuture.delayedExecutor(
                                                    SampleTimings.WorkflowRetryDelay.toMillis(),
                                                    TimeUnit.MILLISECONDS))
                                    .thenCompose(
                                            ignored -> submitWorkflow(orderId, request, replyType));
                        });
    }

    private <T> CompletionStage<T> submitWorkflow(
            String orderId, Object request, Class<T> replyType) {
        return workflowRequest(orderId, request)
                .timeout(SampleTimings.WorkflowTimeout)
                .submit(replyType);
    }

    private static Throwable causeOf(Throwable failure) {
        return failure instanceof CompletionException && failure.getCause() != null
                ? failure.getCause()
                : failure;
    }

    // --8<-- [start:doc-sm-api-request]
    private ZLinkSpotRequestCall workflowRequest(String orderId, Object request) {
        return routes.requestToSpot(orderId, request)
                .instanceSpot(SampleNames.OrderWorkflowSpotType)
                .inMesh(SampleNames.OrderSpotDiscovery);
    }

    // --8<-- [end:doc-sm-api-request]

    private static void validate(Messages.StartOrderReq request) {
        requireText(request.cartId(), "cartId");
        requireText(request.shippingAddressId(), "shippingAddressId");
        requireText(request.paymentMethodId(), "paymentMethodId");
        requireText(request.idempotencyKey(), "idempotencyKey");
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required.");
        }
    }
}
