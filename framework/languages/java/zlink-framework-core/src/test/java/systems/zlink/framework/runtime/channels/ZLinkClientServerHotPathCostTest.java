package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.monitoring.ZLinkClientServerStatus;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.testsupport.ChildJvm;
import systems.zlink.framework.testsupport.JfrAllocations;

import zlink.framework.channel.v1.ChannelHeaderV1;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Hot-path allocation guard: verifies immediate ClientServer send and request allocate zero
 * OperationRegistry entries (Entry/ObservedEntry), zero ZLinkBackendReceived wrappers, zero List12
 * wrappers, zero ZLinkStateLane turn objects (ResultWork/SubmittedTurn/WaitingTurn), and (for send)
 * zero ChannelHeader$Builder instances.
 */
public final class ZLinkClientServerHotPathCostTest {
    private static final int WARMUP = 200;
    private static final int SAMPLES = 100;

    public record CostSend(String value) {}

    public record CostReq(String value) {}

    public record CostRes(String value) {}

    public static final class CostSendHandler implements ZLinkSendHandler<CostSend> {
        static volatile CountDownLatch latch;

        @Override
        public CompletionStage<Void> handle(CostSend message, ZLinkMessageContext context) {
            CountDownLatch current = latch;
            if (current != null) {
                current.countDown();
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class CostReqHandler implements ZLinkRequestHandler<CostReq, CostRes> {
        @Override
        public CompletionStage<CostRes> handle(CostReq request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(new CostRes(request.value()));
        }
    }

    @Test
    void clientServerImmediateSendAndRequestAllocateZeroOperationRegistryAndZeroListWrapper()
            throws Exception {
        ChildJvm.runInAllocationJvm(getClass());
    }

    public static void main(String[] args) throws Exception {
        DefaultZLinkFrameworkOptions srvOpts = new DefaultZLinkFrameworkOptions();
        srvOpts.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.OFF);
        srvOpts.addClientServerChannel("cost")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addSendHandler(CostSendHandler.class, CostSend.class)
                .addRequestHandler(CostReqHandler.class, CostReq.class, CostRes.class);

        try (ZLinkFrameworkRuntime srv =
                ZLinkFrameworkRuntimeTestAccess.start(
                        srvOpts, new ZLinkJavaBackendAdapterFactory())) {
            String ep = srv.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "cost").endpoint();
            DefaultZLinkFrameworkOptions cliOpts = new DefaultZLinkFrameworkOptions();
            cliOpts.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.OFF);
            cliOpts.addClientServerChannel("cost").client().connect(ep);

            try (ZLinkFrameworkRuntime cli =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            cliOpts, new ZLinkJavaBackendAdapterFactory())) {
                awaitReady(cli, "cost");
                ZLinkClientServerClientRuntime clientRuntime =
                        ZLinkFrameworkRuntimeTestAccess.channels(cli)
                                .clientServerClientRuntime("cost");

                // Warmup send and request paths.
                CountDownLatch warmSends = new CountDownLatch(WARMUP);
                CostSendHandler.latch = warmSends;
                for (int i = 0; i < WARMUP; i++) {
                    cli.client()
                            .sendToChannel("cost", new CostSend("w"))
                            .submit()
                            .toCompletableFuture()
                            .join();
                }
                assertTrue(warmSends.await(5, TimeUnit.SECONDS));
                for (int i = 0; i < WARMUP; i++) {
                    CostRes res =
                            cli.client()
                                    .requestToChannel("cost", new CostReq("w"))
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(CostRes.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS);
                    assertEquals("w", res.value());
                }

                // Measure 100 immediate ClientServer sends on caller thread.
                CountDownLatch sendLatch = new CountDownLatch(SAMPLES);
                CostSendHandler.latch = sendLatch;
                List<JfrAllocations.Event> sendEvents =
                        JfrAllocations.record(
                                () -> {
                                    for (int i = 0; i < SAMPLES; i++) {
                                        CompletionStage<Void> s =
                                                cli.client()
                                                        .sendToChannel("cost", new CostSend("s"))
                                                        .submit();
                                        assertTrue(
                                                systems.zlink.framework.runtime.internal.calls
                                                        .ZLinkOneWayCalls.isImmediateAdmission(s));
                                    }
                                });
                assertTrue(sendLatch.await(5, TimeUnit.SECONDS));

                // Measure 100 immediate ClientServer requests on caller thread.
                long bpBefore = clientRuntime.backpressuredRegistrationCount();
                List<JfrAllocations.Event> reqEvents =
                        JfrAllocations.record(
                                () -> {
                                    for (int i = 0; i < SAMPLES; i++) {
                                        CostRes res =
                                                cli.client()
                                                        .requestToChannel("cost", new CostReq("r"))
                                                        .timeout(Duration.ofSeconds(3))
                                                        .submit(CostRes.class)
                                                        .toCompletableFuture()
                                                        .get(3, TimeUnit.SECONDS);
                                        assertEquals("r", res.value());
                                    }
                                });
                long bpAfter = clientRuntime.backpressuredRegistrationCount();

                String callerFrame = ZLinkClientServerHotPathCostTest.class.getName() + ".main";
                List<JfrAllocations.Event> callerSend = filterByFrame(sendEvents, callerFrame);
                List<JfrAllocations.Event> callerReq = filterByFrame(reqEvents, callerFrame);

                long sendList12 = countType(callerSend, "java.util.ImmutableCollections$List12");
                long sendHeaderBuilder =
                        countType(
                                callerSend, ChannelHeaderV1.ChannelHeader.Builder.class.getName());
                long sendMultipart =
                        countType(callerSend, ZLinkFrameworkMultipartView.class.getName());
                long sendStateLaneTurn = countStateLaneTurns(callerSend);
                long sendOpEntry = countOperationEntries(callerSend);

                long reqList12 = countType(callerReq, "java.util.ImmutableCollections$List12");
                long reqBackendReceived =
                        countType(callerReq, ZLinkBackendReceived.class.getName());
                long reqMultipart =
                        countType(callerReq, ZLinkFrameworkMultipartView.class.getName());
                long reqStateLaneTurn = countStateLaneTurns(callerReq);
                long reqOpEntry = countOperationEntries(callerReq);

                // Positive control: confirm JFR captures the concrete ZLinkStateLane turn class.
                List<JfrAllocations.Event> controlEvents =
                        JfrAllocations.record(
                                () -> {
                                    var lane =
                                            new systems.zlink.framework.runtime.internal.execution
                                                    .ZLinkStateLane();
                                    for (int i = 0; i < SAMPLES; i++) {
                                        lane.submitTurn(
                                                        () ->
                                                                CompletableFuture.completedFuture(
                                                                        Boolean.TRUE),
                                                        true)
                                                .toCompletableFuture()
                                                .join();
                                    }
                                });
                long controlStateLaneTurn = countStateLaneTurns(controlEvents);
                assertTrue(
                        controlStateLaneTurn > 0,
                        "positive control must capture ZLinkStateLane turn allocations in JFR");

                System.out.printf(
                        "HOTPATH_SEND samples=%d totalCallerAllocs=%d list12=%d headerBuilder=%d"
                                + " multipart=%d stateLaneTurn=%d opEntry=%d%n",
                        SAMPLES,
                        callerSend.size(),
                        sendList12,
                        sendHeaderBuilder,
                        sendMultipart,
                        sendStateLaneTurn,
                        sendOpEntry);
                System.out.printf(
                        "HOTPATH_REQ samples=%d totalCallerAllocs=%d list12=%d backendReceived=%d"
                                + " multipart=%d stateLaneTurn=%d opEntry=%d bpRegs=%d"
                                + " controlStateLaneTurn=%d%n",
                        SAMPLES,
                        callerReq.size(),
                        reqList12,
                        reqBackendReceived,
                        reqMultipart,
                        reqStateLaneTurn,
                        reqOpEntry,
                        bpAfter - bpBefore,
                        controlStateLaneTurn);
                printTopAllocations("SEND_TOP", callerSend);
                printTopAllocations("REQ_TOP", callerReq);

                assertEquals(
                        0,
                        sendOpEntry,
                        "immediate send must allocate 0 OperationRegistry Entry/ObservedEntry");
                assertEquals(
                        0,
                        sendStateLaneTurn,
                        "immediate send must allocate 0 ZLinkStateLane turn objects");
                assertEquals(0, sendList12, "immediate send must allocate 0 List12 wrappers");
                assertEquals(
                        0,
                        sendHeaderBuilder,
                        "immediate prepared send must allocate 0 ChannelHeader$Builder");
                assertEquals(
                        SAMPLES,
                        sendMultipart,
                        "immediate send must allocate at most 1 MultipartView (payload only, not #2)");

                assertEquals(
                        0,
                        bpAfter - bpBefore,
                        "immediate request must register 0 backpressured entries");
                assertEquals(
                        0,
                        reqOpEntry,
                        "immediate request must allocate 0 OperationRegistry Entry/ObservedEntry");
                assertEquals(
                        0,
                        reqBackendReceived,
                        "immediate request must allocate 0 ZLinkBackendReceived");
                assertEquals(
                        0,
                        reqStateLaneTurn,
                        "immediate request must allocate 0 ZLinkStateLane turn objects");
                assertEquals(0, reqList12, "immediate request must allocate 0 List12 wrappers");
                assertEquals(
                        SAMPLES,
                        reqMultipart,
                        "immediate request must allocate at most 1 MultipartView (payload only, not #2)");
            }
        }
    }

    private static long countStateLaneTurns(List<JfrAllocations.Event> events) {
        String prefix =
                "systems.zlink.framework.runtime.internal.execution.ZLinkStateLane$";
        return countType(events, prefix + "ResultWork")
                + countType(events, prefix + "SubmittedTurn")
                + countType(events, prefix + "WaitingTurn");
    }

    private static long countOperationEntries(List<JfrAllocations.Event> events) {
        String base = ZLinkServiceOperationRegistry.class.getName();
        return countType(events, base + "$Entry") + countType(events, base + "$ObservedEntry");
    }

    private static List<JfrAllocations.Event> filterByFrame(
            List<JfrAllocations.Event> events, String framePrefix) {
        return events.stream()
                .filter(e -> e.frames().stream().anyMatch(f -> f.startsWith(framePrefix)))
                .toList();
    }

    private static long countType(List<JfrAllocations.Event> events, String className) {
        return JfrAllocations.count(events, e -> className.equals(e.type()));
    }

    private static void printTopAllocations(String label, List<JfrAllocations.Event> events) {
        Map<String, Long> byType =
                events.stream()
                        .collect(
                                Collectors.groupingBy(
                                        JfrAllocations.Event::type, Collectors.counting()));
        String summary =
                byType.entrySet().stream()
                        .sorted((a, b) -> Long.compare(b.getValue(), a.getValue()))
                        .limit(12)
                        .map(e -> e.getKey() + "=" + e.getValue())
                        .collect(Collectors.joining(", "));
        System.out.println(label + ": " + summary);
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
