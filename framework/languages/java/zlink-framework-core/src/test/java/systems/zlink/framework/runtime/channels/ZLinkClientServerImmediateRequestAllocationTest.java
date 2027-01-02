package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.monitoring.ZLinkClientServerStatus;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.testsupport.ChildJvm;
import systems.zlink.framework.testsupport.JfrAllocations;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Verifies that {@link ZLinkClientServerClientRuntime#observeImmediateRequest} does not allocate
 * {@link AtomicBoolean} on immediate OK ClientServer requests.
 */
public final class ZLinkClientServerImmediateRequestAllocationTest {
    private static final int WARMUP = 200;
    private static final int SAMPLES = 100;

    public record Ping(String value) {}

    public record Pong(String value) {}

    public static final class PingHandler implements ZLinkRequestHandler<Ping, Pong> {
        @Override
        public CompletionStage<Pong> handle(Ping request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(new Pong(request.value()));
        }
    }

    @Test
    void observeImmediateRequestAllocatesZeroAtomicBooleans() throws Exception {
        ChildJvm.runInAllocationJvm(getClass());
    }

    public static void main(String[] args) throws Exception {
        DefaultZLinkFrameworkOptions srvOpts = new DefaultZLinkFrameworkOptions();
        srvOpts.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.OFF);
        srvOpts.addClientServerChannel("imm")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(PingHandler.class, Ping.class, Pong.class);

        try (ZLinkFrameworkRuntime srv =
                ZLinkFrameworkRuntimeTestAccess.start(
                        srvOpts, new ZLinkJavaBackendAdapterFactory())) {
            String ep = srv.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "imm").endpoint();
            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.OFF);
            cliOpts.addClientServerChannel("imm").client().connect(ep);

            try (ZLinkFrameworkRuntime cli =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            cliOpts, new ZLinkJavaBackendAdapterFactory())) {
                awaitReady(cli, "imm");
                for (int i = 0; i < WARMUP; i++) {
                    Pong pong =
                            cli.client()
                                    .requestToChannel("imm", new Ping("w"))
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(Pong.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS);
                    assertEquals("w", pong.value());
                }

                List<JfrAllocations.Event> events =
                        JfrAllocations.record(
                                () -> {
                                    for (int i = 0; i < SAMPLES; i++) {
                                        Pong pong =
                                                cli.client()
                                                        .requestToChannel("imm", new Ping("r"))
                                                        .timeout(Duration.ofSeconds(3))
                                                        .submit(Pong.class)
                                                        .toCompletableFuture()
                                                        .get(3, TimeUnit.SECONDS);
                                        assertEquals("r", pong.value());
                                    }
                                });

                String observeFrame =
                        ZLinkClientServerClientRuntime.class.getName() + ".observeImmediateRequest";
                String acceptFrame =
                        ZLinkClientServerClientRuntime.class.getName()
                                + "$ImmediateRequestState.accept";
                String stateClass =
                        ZLinkClientServerClientRuntime.class.getName() + "$ImmediateRequestState";
                String forwardCancelFrame =
                        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.class
                                        .getName()
                                + ".forwardCancellation";
                String uniWhenCompleteStageFrame =
                        CompletableFuture.class.getName() + ".uniWhenCompleteStage";
                String replyFrame =
                        ZLinkChannelDispatchReporter.class.getName() + ".encodeRegisteredReply";
                String headerEncodingClass =
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.class
                                        .getName()
                                + "$HeaderEncoding";
                String envelopeClass =
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.class
                                .getName();
                String recordCodecClass =
                        systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec.class
                                .getName();
                String invokerClass = ZLinkChannelHandlerInvoker.class.getName();
                String invokeRequestFrame = invokerClass + ".invokeRequestHandler";
                String runtimeClass = ZLinkClientServerClientRuntime.class.getName();
                String messageClass = systems.zlink.contracts.messaging.Message.class.getName();
                String channelCallsRequestFrame =
                        ZLinkChannelCalls.class.getName() + ".requestToChannel";
                String channelRequestCallInitFrame = ChannelRequestCall.class.getName() + ".<init>";
                String channelRequestSubmitDirectFrame =
                        ChannelRequestCall.class.getName() + ".submitClientDirect";
                String deliveryClass =
                        systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceCompletionDispatcher.class
                                        .getName()
                                + "$Delivery";
                String requestStageClass =
                        systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages.class
                                        .getName()
                                + "$RequestStage";
                String cancellationFutureClass =
                        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.class
                                        .getName()
                                + "$CancellationFuture";

                long stateAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        stateClass.equals(e.type())
                                                && e.frames().contains(observeFrame));
                long atomicBooleanAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        AtomicBoolean.class.getName().equals(e.type())
                                                && e.frames().contains(observeFrame));
                long forwardCancelWhenComplete =
                        JfrAllocations.count(
                                events,
                                e ->
                                        e.frames().contains(forwardCancelFrame)
                                                && (e.frames().contains(uniWhenCompleteStageFrame)
                                                        || "java.util.concurrent.CompletableFuture$UniWhenComplete"
                                                                .equals(e.type())));
                long immediateAcceptLambdas =
                        JfrAllocations.count(
                                events,
                                e ->
                                        e.type().startsWith(runtimeClass)
                                                && e.type().contains("$$Lambda")
                                                && e.frames().contains(acceptFrame));
                long replyMessageAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        messageClass.equals(e.type())
                                                && e.frames().contains(replyFrame));
                long replyHeaderEncodingAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        headerEncodingClass.equals(e.type())
                                                && e.frames().contains(replyFrame));
                long replyCodecLambdas =
                        JfrAllocations.count(
                                events,
                                e ->
                                        e.type().contains("$$Lambda")
                                                && (e.type().startsWith(envelopeClass)
                                                        || e.type().startsWith(recordCodecClass))
                                                && e.frames().contains(replyFrame));
                long invokeRequestCfAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        CompletableFuture.class.getName().equals(e.type())
                                                && e.frames().contains(invokeRequestFrame));
                long invokeRequestLambdas =
                        JfrAllocations.count(
                                events,
                                e ->
                                        e.type().startsWith(invokerClass)
                                                && e.type().contains("$$Lambda")
                                                && e.frames().contains(invokeRequestFrame));
                long deliveryAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        deliveryClass.equals(e.type())
                                                && e.frames().contains(observeFrame));
                long requestStageAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        requestStageClass.equals(e.type())
                                                && e.frames().contains(observeFrame));
                long extraCancellationFutureAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        cancellationFutureClass.equals(e.type())
                                                && e.frames().contains(observeFrame));
                long channelRequestAtomicBooleans =
                        JfrAllocations.count(
                                events,
                                e ->
                                        AtomicBoolean.class.getName().equals(e.type())
                                                && e.frames()
                                                        .contains(channelRequestCallInitFrame));
                long channelRequestOptionals =
                        JfrAllocations.count(
                                events,
                                e ->
                                        java.util.Optional.class.getName().equals(e.type())
                                                && (e.frames().contains(channelCallsRequestFrame)
                                                        || e.frames()
                                                                .contains(
                                                                        channelRequestSubmitDirectFrame)));
                long decoderLambdas =
                        JfrAllocations.count(
                                events,
                                e ->
                                        e.type().startsWith(ChannelRequestCall.class.getName())
                                                && e.type().contains("$$Lambda")
                                                && e.frames()
                                                        .contains(channelRequestSubmitDirectFrame));

                System.out.printf(
                        "IMMEDIATE_REQ samples=%d immediateRequestState=%d"
                                + " observeImmediateRequest_AtomicBoolean=%d"
                                + " forwardCancellation_whenComplete=%d"
                                + " immediateAcceptLambdas=%d"
                                + " replyMessageAllocs=%d"
                                + " replyHeaderEncodingAllocs=%d"
                                + " replyCodecLambdas=%d"
                                + " invokeRequestCfAllocs=%d"
                                + " invokeRequestLambdas=%d"
                                + " deliveryAllocs=%d"
                                + " requestStageAllocs=%d"
                                + " extraCancellationFutureAllocs=%d"
                                + " channelRequestAtomicBooleans=%d"
                                + " channelRequestOptionals=%d"
                                + " decoderLambdas=%d%n",
                        SAMPLES,
                        stateAllocs,
                        atomicBooleanAllocs,
                        forwardCancelWhenComplete,
                        immediateAcceptLambdas,
                        replyMessageAllocs,
                        replyHeaderEncodingAllocs,
                        replyCodecLambdas,
                        invokeRequestCfAllocs,
                        invokeRequestLambdas,
                        deliveryAllocs,
                        requestStageAllocs,
                        extraCancellationFutureAllocs,
                        channelRequestAtomicBooleans,
                        channelRequestOptionals,
                        decoderLambdas);
                assertTrue(
                        stateAllocs >= SAMPLES,
                        "expected at least "
                                + SAMPLES
                                + " ImmediateRequestState allocations, got "
                                + stateAllocs);
                assertEquals(
                        0,
                        atomicBooleanAllocs,
                        "observeImmediateRequest must allocate 0 AtomicBoolean instances");
                assertEquals(
                        0,
                        forwardCancelWhenComplete,
                        "forwardCancellation must allocate 0 whenComplete fallback stages");
                assertEquals(
                        0,
                        immediateAcceptLambdas,
                        "ImmediateRequestState.accept must allocate 0 capturing lambdas");
                assertTrue(
                        replyMessageAllocs >= SAMPLES,
                        "expected positive control reply Message allocations >= "
                                + SAMPLES
                                + ", got "
                                + replyMessageAllocs);
                assertEquals(
                        0,
                        replyHeaderEncodingAllocs,
                        "encodeRegisteredReply must allocate 0 HeaderEncoding instances");
                assertEquals(
                        0,
                        replyCodecLambdas,
                        "encodeRegisteredReply must allocate 0 Envelope/RecordCodec" + " lambdas");
                assertTrue(
                        invokeRequestCfAllocs >= SAMPLES,
                        "expected positive control invokeRequestHandler CompletableFuture"
                                + " allocations >= "
                                + SAMPLES
                                + ", got "
                                + invokeRequestCfAllocs);
                assertEquals(
                        0,
                        invokeRequestLambdas,
                        "invokeRequestHandler must allocate 0 ZLinkChannelHandlerInvoker lambdas"
                                + " on sync completed futures");
                assertEquals(
                        0,
                        deliveryAllocs,
                        "observeImmediateRequest must allocate 0 CompletionDispatcher$Delivery"
                                + " wrappers");
                assertEquals(
                        0,
                        requestStageAllocs,
                        "observeImmediateRequest must allocate 0 ZLinkRequestStages$RequestStage"
                                + " wrappers");
                assertEquals(
                        0,
                        extraCancellationFutureAllocs,
                        "observeImmediateRequest must allocate 0 extra CancellationFuture"
                                + " instances");
                assertEquals(
                        0,
                        channelRequestAtomicBooleans,
                        "ChannelRequestCall must allocate 0 AtomicBoolean instances");
                assertEquals(
                        0,
                        channelRequestOptionals,
                        "requestToChannel/submitClientDirect must allocate 0 Optional instances");
                assertEquals(
                        0,
                        decoderLambdas,
                        "ChannelRequestCall.submitClientDirect must allocate 0 decoder lambdas");
            }
        }
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime, String channel)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        ZLinkClientServerStatus st = runtime.clientServerRuntime().snapshot(channel);
        while (!st.isReady() && System.nanoTime() < deadline) {
            Thread.sleep(20);
            st = runtime.clientServerRuntime().snapshot(channel);
        }
        assertTrue(st.isReady(), "channel must become ready: " + st);
    }
}
