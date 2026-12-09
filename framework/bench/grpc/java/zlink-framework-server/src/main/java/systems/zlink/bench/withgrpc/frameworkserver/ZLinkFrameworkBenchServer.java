/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.frameworkserver;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;

import systems.zlink.bench.withgrpc.shared.Args;
import systems.zlink.bench.withgrpc.shared.BenchContract;
import systems.zlink.bench.withgrpc.shared.BenchGamePayload;
import systems.zlink.bench.withgrpc.shared.BenchServerMetrics;
import systems.zlink.bench.withgrpc.shared.BenchStatsServer;
import systems.zlink.bench.withgrpc.shared.BenchTypedPayload;
import systems.zlink.bench.withgrpc.shared.MeasurementTiming;
import systems.zlink.bench.withgrpc.shared.RawWire;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RecvResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.channels.BenchApplicationDispatch;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import systems.zlink.framework.codecs.protobuf.ZLinkProtobufCodec;
import systems.zlink.framework.configuration.ZLinkUnhandledDispatchAction;
import systems.zlink.framework.spring.EnableZLinkFramework;
import systems.zlink.framework.spring.ZLinkFrameworkAutoConfiguration;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;

import java.nio.ByteBuffer;
import java.util.OptionalLong;

/**
 * {@code zlink-framework-<lang>} server, java row.
 *
 * <p>RouteMesh ROUTER&lt;-&gt;ROUTER with node-direct request and send handlers. The host is the
 * Spring Boot starter, which is the public way to stand up {@code zlink-framework-core} -- the
 * analogue of .NET's {@code Zlink.Framework.AspNetCore} and node's {@code @zlink-systems/nestjs}.
 * No internal package of the framework is touched (G4).
 */
@EnableZLinkFramework
@SpringBootApplication(proxyBeanMethods = false)
public class ZLinkFrameworkBenchServer {
    private static final ZLinkServiceM6AWireCodec SERVICE_WIRE =
            new ZLinkServiceM6AWireCodec();
    // These are handed to the context as @Bean METHODS, not as singletons registered
    // on the bean factory. A registered singleton has an instance but no bean
    // DEFINITION, and the framework's Spring handler factory asks whether each
    // constructor dependency is a prototype -- a question that can only be answered
    // from a definition. A handler that depends on a registered singleton therefore
    // cannot be constructed, and the dispatcher swallows that failure silently: the
    // send is traced received/admitted/dispatched, the sender is told it succeeded,
    // and the handler never runs. This wiring is what makes the send row measurable.
    private static final BenchServerMetrics METRICS = new BenchServerMetrics();
    private static volatile String listenEndpoint = "tcp://127.0.0.1:5254";
    private static volatile boolean jsonImplementation;

    public static void main(String[] args) throws Exception {
        MeasurementTiming.initialize();
        String endpoint = Args.value(args, "--endpoint", "tcp://127.0.0.1:5254");
        String metricsUrl = Args.value(args, "--metrics-url", "http://127.0.0.1:5255");
        jsonImplementation =
                "zlink-framework-java-json"
                        .equals(Args.value(args, "--implementation", "zlink-framework-java"));
        BenchServerMetrics metrics = METRICS;
        listenEndpoint = endpoint;

        if (!jsonImplementation && ladderMode()) {
            runLadderL0(endpoint, metricsUrl, metrics);
            return;
        }

        try (var context =
                new SpringApplicationBuilder(ZLinkFrameworkBenchServer.class)
                        .web(WebApplicationType.NONE)
                        .bannerMode(org.springframework.boot.Banner.Mode.OFF)
                        .run(args)) {

            var stats =
                    BenchStatsServer.start(
                            metricsUrl,
                            metrics,
                            "{\"implementation\":\""
                                    + (jsonImplementation
                                            ? "zlink-framework-java-json"
                                            : "zlink-framework-java")
                                    + "\","
                                    + "\"host\":\"zlink-framework-spring-boot-starter\","
                                    + "\"codec\":\""
                                    + (jsonImplementation
                                            ? "default-typed-json"
                                            : "zlink-framework-codec-protobuf")
                                    + "\","
                                    + "\"endpoint\":\""
                                    + endpoint
                                    + "\"}");
            try {
                System.err.println(
                        "[framework-server] endpoint=" + endpoint + " stats=" + metricsUrl);
                if (System.in.read() < 0) {
                    Thread.currentThread().join();
                }
            } finally {
                stats.stop(0);
            }
        }
    }

    /** Ladder L0–L3: blocking binding receive and direct benchmark handler. */
    private static void runLadderL0(
            String endpoint, String metricsUrl, BenchServerMetrics metrics) throws Exception {
        try (var scopeContext = handlerActivationLadder()
                        ? new AnnotationConfigApplicationContext() : null;
                Context context = Zlink.createContext();
                RouterSocket router = context.createRouterSocket()) {
            router.setRoutingId(RoutingId.from(BenchContract.SERVER_ROUTING_ID));
            router.options().mandatory(true);
            router.bind(endpoint);
            var stats = BenchStatsServer.start(
                    metricsUrl,
                    metrics,
                    "{\"implementation\":\"zlink-framework-java-ladder\","
                            + "\"shape\":\"binding receive and protobuf reply\","
                            + "\"endpoint\":\"" + endpoint + "\"}");
            ZLinkHandlerActivator activator = null;
            if (scopeContext != null) {
                scopeContext.registerBean(BenchServerMetrics.class, () -> metrics);
                scopeContext.refresh();
                activator = new ZLinkFrameworkAutoConfiguration()
                        .zlinkHandlerFactory(scopeContext.getAutowireCapableBeanFactory());
                activator.prepare(LadderPayloadHandler.class);
            }
            var handlerActivator = activator;
            Thread owner = new Thread(
                    () -> {
                        if (ownerLadder()) pumpLadderL5(router, metrics, handlerActivator);
                        else pumpLadderL0(router, metrics);
                    }, "bench-framework-ladder-owner");
            owner.setDaemon(true);
            try {
                owner.start();
                System.err.println("[framework-l0] endpoint=" + endpoint
                        + " stats=" + metricsUrl);
                if (System.in.read() < 0) {
                    Thread.currentThread().join();
                }
            } finally {
                context.shutdown();
                owner.join();
                stats.stop(0);
            }
        }
    }

    private static void pumpLadderL0(RouterSocket router, BenchServerMetrics metrics) {
        boolean permitsEnabled = System.getenv("ZLINK_BENCH_LADDER_L1") != null
                || System.getenv("ZLINK_BENCH_LADDER_L2") != null
                || System.getenv("ZLINK_BENCH_LADDER_L3") != null
                || typedLadder();
        ZLinkApplicationJobQueue permits = permitsEnabled
                ? new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.empty(),
                        ZLinkApplicationJobQueue.productionProcessorCandidates(null))
                : null;
        try (Received received = new Received()) {
            while (true) {
                ZLinkApplicationJobQueue.Permit permit = null;
                try {
                    if (permitsEnabled) {
                        permit = permits.acquireBlocking(
                                ZLinkApplicationJobQueue.Origin.REMOTE);
                    }
                    if (!router.recv(received, RecvFlags.NONE)) {
                        continue;
                    }
                    if (permit != null) {
                        permit.handlerStarted();
                        permit = null;
                    }
                    handleLadderL0(received, metrics);
                } catch (ZlinkRecvException failure) {
                    if (failure.getResult() == RecvResult.TERMINATED) {
                        return;
                    }
                    if (failure.getResult() != RecvResult.NO_DATA) {
                        metrics.recordError();
                        System.err.println("L0 receive failed: " + failure);
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (RuntimeException failure) {
                    metrics.recordError();
                    System.err.println("L0 owner failed: " + failure);
                } finally {
                    if (permit != null) {
                        permit.close();
                    }
                }
            }
        } finally {
            if (permits != null) {
                permits.close();
            }
        }
    }

    private static void pumpLadderL5(
            RouterSocket router, BenchServerMetrics metrics, ZLinkHandlerActivator activator) {
        try (var dispatch = new BenchApplicationDispatch();
                var permits = new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED, OptionalLong.empty(),
                        ZLinkApplicationJobQueue.productionProcessorCandidates(dispatch.executor()))) {
            while (true) {
                var budget = new ZLinkReceiveBatchBudget();
                while (budget.canReceiveNext()) {
                    var received = new Received();
                    ZLinkApplicationJobQueue.Permit permit = null;
                    boolean queued = false;
                    try {
                        permit = permits.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
                        var flags = budget.messageCount() == 0 ? RecvFlags.NONE : RecvFlags.DONT_WAIT;
                        if (!router.recv(received, flags)) break;
                        budget.record(ZLinkReceiveBatchBudget.bytesOf(received.parts()));
                        dispatch.submit(permit, received,
                                () -> handleLadderL3(received, metrics, true,
                                        ZLinkApplicationJobContext::beforeFirstApplicationInstruction,
                                        activator),
                                error -> {
                                    metrics.recordError();
                                    System.err.println("L5 worker failed: " + error);
                                });
                        queued = true;
                    } catch (ZlinkRecvException failure) {
                        if (failure.getResult() == RecvResult.TERMINATED) return;
                        if (failure.getResult() == RecvResult.NO_DATA) break;
                        throw failure;
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    } finally {
                        if (!queued) {
                            if (permit != null) permit.abandonReservation();
                            received.close();
                        }
                    }
                }
            }
        } catch (RuntimeException failure) {
            metrics.recordError();
            System.err.println("L5 receive failed: " + failure);
        }
    }

    private static boolean handlerActivationLadder() {
        return ownerLadder() && System.getenv("ZLINK_BENCH_LADDER_L6") != null;
    }

    private static boolean ownerLadder() {
        return System.getenv("ZLINK_BENCH_LADDER_L5") != null;
    }

    private static boolean ladderMode() {
        return System.getenv("ZLINK_BENCH_LADDER_L0") != null
                || System.getenv("ZLINK_BENCH_LADDER_L1") != null
                || System.getenv("ZLINK_BENCH_LADDER_L2") != null
                || System.getenv("ZLINK_BENCH_LADDER_L3") != null
                || typedLadder();
    }

    private static boolean typedLadder() {
        return System.getenv("ZLINK_BENCH_LADDER_L4") != null || ownerLadder();
    }

    private static void handleLadderL0(Received received, BenchServerMetrics metrics) {
        if (typedLadder()) {
            handleLadderL3(received, metrics, true);
            return;
        }
        if (System.getenv("ZLINK_BENCH_LADDER_L3") != null) {
            handleLadderL3(received, metrics, false);
            return;
        }
        var parts = received.parts();
        if (parts.isEmpty()) {
            metrics.recordError();
            return;
        }
        if (System.getenv("ZLINK_BENCH_LADDER_L2") != null) {
            var header = ZLinkChannelEnvelope.decodeHeader(parts.getFirst().dataBuffer(), false);
            int expectedKind = received.replyToken().isPresent()
                    ? ZLinkChannelEnvelope.KIND_REQUEST
                    : ZLinkChannelEnvelope.KIND_COMMAND;
            if (header.kind() != expectedKind
                    || !BenchContract.CHANNEL_NAME.equals(header.channelName())
                    || !"BenchPayload".equals(header.messageName())
                    || !"application/x-protobuf".equals(header.contentType())) {
                metrics.recordError();
                return;
            }
        }
        var body = RawWire.decodeBenchPayloadBody(parts.getLast().dataBuffer());
        if (body == null) {
            metrics.recordError();
            return;
        }
        metrics.record(body);
        if (received.replyToken().isPresent()) {
            try (Message header = Message.from(RawWire.RESPONSE_ENVELOPE);
                    Message replyBody = RawWire.encodeBenchPayloadMessage(body)) {
                received.reply().message(header).message(replyBody).submit();
            }
        }
    }

    private static void handleLadderL3(
            Received received, BenchServerMetrics metrics, boolean typed) {
        handleLadderL3(received, metrics, typed, null, null);
    }

    private static void handleLadderL3(
            Received received, BenchServerMetrics metrics, boolean typed,
            Runnable beforeHandler, ZLinkHandlerActivator activator) {
        var wireParts = received.parts();
        if (wireParts.size() != 2) {
            metrics.recordError();
            return;
        }
        long correlation = 0;
        try {
            if (received.replyToken().isPresent()) {
                var serviceHeader = SERVICE_WIRE.decodeChannelRequestHeader(
                        wireParts.getFirst().toByteArray());
                if (!BenchContract.CHANNEL_NAME.equals(serviceHeader.channelName())) {
                    metrics.recordError();
                    return;
                }
                correlation = serviceHeader.correlation();
            } else if (!BenchContract.CHANNEL_NAME.equals(
                    SERVICE_WIRE.decodeChannelSendHeader(wireParts.getFirst().toByteArray()))) {
                metrics.recordError();
                return;
            }
        } catch (RuntimeException invalid) {
            metrics.recordError();
            return;
        }
        final long replyCorrelation = correlation;
        try (var parts = ZLinkServiceM6AWireCodec.decodeFrameworkMultipartFrameView(
                wireParts.get(1).dataBuffer())) {
            if (parts.size() != 2) {
                metrics.recordError();
                return;
            }
            var header = ZLinkChannelEnvelope.decodeHeader(parts.getFirst().dataBuffer(), false);
            int expectedKind = received.replyToken().isPresent()
                    ? ZLinkChannelEnvelope.KIND_REQUEST
                    : ZLinkChannelEnvelope.KIND_COMMAND;
            if (header.kind() != expectedKind
                    || !BenchContract.CHANNEL_NAME.equals(header.channelName())
                    || !"BenchPayload".equals(header.messageName())
                    || !(typed ? BenchTypedPayload.CONTENT_TYPE : "application/x-protobuf")
                            .equals(header.contentType())) {
                metrics.recordError();
                return;
            }
            if (typed) {
                var payload = BenchTypedPayload.decode(parts.getLast().dataBuffer());
                if (activator == null) {
                    if (beforeHandler != null) beforeHandler.run();
                    metrics.record(ByteBuffer.wrap(payload.body()));
                } else {
                    payload = invokeLadderHandler(activator, payload, beforeHandler);
                }
                if (received.replyToken().isPresent()) {
                    var response = ZLinkChannelEnvelope.encode(
                            ZLinkChannelEnvelope.reply(header), payload.encode());
                    try (Message framed = ZLinkServiceM6AWireCodec.encodeFrameworkMultipartMessage(response);
                            Message serviceHeader = Message.from(
                                    SERVICE_WIRE.encodeReplyHeader(replyCorrelation, 0, 0))) {
                        received.reply().message(serviceHeader).message(framed).submit();
                    } finally {
                        ZLinkFrameworkMultipartView.closeAll(response);
                    }
                }
                return;
            }
            var body = RawWire.decodeBenchPayloadBody(parts.getLast().dataBuffer());
            if (body == null) {
                metrics.recordError();
                return;
            }
            metrics.record(body);
            if (received.replyToken().isPresent()) {
                try (Message responseBody = RawWire.encodeBenchPayloadMessage(body)) {
                    var response = ZLinkChannelEnvelope.encode(
                            ZLinkChannelEnvelope.reply(header), responseBody);
                    try (Message framed = ZLinkServiceM6AWireCodec.encodeFrameworkMultipartMessage(response);
                            Message serviceHeader = Message.from(
                                    SERVICE_WIRE.encodeReplyHeader(replyCorrelation, 0, 0))) {
                        received.reply().message(serviceHeader).message(framed).submit();
                    } finally {
                        ZLinkFrameworkMultipartView.closeAll(response);
                    }
                }
            }
        }
    }

    private static BenchTypedPayload invokeLadderHandler(
            ZLinkHandlerActivator activator, BenchTypedPayload payload, Runnable beforeHandler) {
        var activation = ZLinkHandlerInstanceOwner.openActivation(
                activator, LadderPayloadHandler.class);
        var handler = (LadderPayloadHandler) ZLinkHandlerInstanceOwner.createSingle(
                activation, LadderPayloadHandler.class);
        try {
            beforeHandler.run();
            return handler.handle(payload);
        } finally {
            ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
        }
    }

    public static final class LadderPayloadHandler {
        private final BenchServerMetrics metrics;

        public LadderPayloadHandler(BenchServerMetrics metrics) {
            this.metrics = metrics;
        }

        BenchTypedPayload handle(BenchTypedPayload payload) {
            metrics.record(ByteBuffer.wrap(payload.body()));
            return payload;
        }
    }

    /** Carries the listen endpoint into the configurer without a system property. */
    public record BenchEndpoint(String value) {}

    @Bean
    BenchServerMetrics benchMetrics() {
        return METRICS;
    }

    @Bean
    BenchEndpoint benchEndpoint() {
        return new BenchEndpoint(listenEndpoint);
    }

    @Bean
    ZLinkFrameworkConfigurer benchFramework(BenchEndpoint endpoint) {
        return options -> {
            if (!jsonImplementation) {
                options.codecs().use(ZLinkProtobufCodec.defaultCodec());
            }
            // A send that finds no handler is dropped silently by default, which
            // would reach the client as a throughput of zero with no explanation.
            // G3 counts what the SERVER received, so the server has to say when it
            // received something it could not dispatch.
            if (System.getenv("BENCH_FLOW_TRACE") != null) {
                options.configureDispatch()
                        .messageFlow(
                                systems.zlink.framework.configuration.ZLinkMessageFlowLogMode
                                        .NORMAL);
            }
            if (System.getenv("BENCH_DISPATCH_PROBE") != null) {
                options.useFilter(BenchDispatchProbeFilter.class);
            }
            options.configureDispatch()
                    .unhandled()
                    .setSend(ZLinkUnhandledDispatchAction.LOG_AND_DROP);
            var mesh =
                    options.addRouteMesh(BenchContract.MESH_NAME)
                            .listen(endpoint.value())
                            .setRoutingId(RoutingId.from(BenchContract.SERVER_ROUTING_ID));
            if (jsonImplementation) {
                mesh.addRouteRequestHandler(
                                BenchGameEchoHandler.class,
                                BenchGamePayload.class,
                                BenchGamePayload.class)
                        .addRouteSendHandler(BenchGameCommandHandler.class, BenchGamePayload.class);
            } else {
                mesh.addRouteRequestHandler(
                                BenchEchoHandler.class,
                                systems.zlink.bench.withgrpc.proto.BenchPayload.class,
                                systems.zlink.bench.withgrpc.proto.BenchPayload.class)
                        .addRouteSendHandler(
                                BenchCommandHandler.class,
                                systems.zlink.bench.withgrpc.proto.BenchPayload.class);
            }
            // Kotlin reuses this server and still addresses the channel. Both public
            // namespaces use the same handlers, codec and metrics.
            if (!jsonImplementation) {
                mesh.channelName(BenchContract.CHANNEL_NAME)
                        .server()
                        .addRequestHandler(
                                BenchEchoHandler.class,
                                systems.zlink.bench.withgrpc.proto.BenchPayload.class,
                                systems.zlink.bench.withgrpc.proto.BenchPayload.class)
                        .addRouteSendHandler(
                                BenchCommandHandler.class,
                                systems.zlink.bench.withgrpc.proto.BenchPayload.class);
            }
        };
    }

    @Bean
    BenchDispatchProbeFilter benchDispatchProbeFilter() {
        return new BenchDispatchProbeFilter();
    }

    @Bean
    BenchEchoHandler benchEchoHandler(BenchServerMetrics metrics) {
        return new BenchEchoHandler(metrics);
    }

    @Bean
    BenchCommandHandler benchCommandHandler(BenchServerMetrics metrics) {
        return new BenchCommandHandler(metrics);
    }

    @Bean
    BenchGameEchoHandler benchGameEchoHandler(BenchServerMetrics metrics) {
        return new BenchGameEchoHandler(metrics);
    }

    @Bean
    BenchGameCommandHandler benchGameCommandHandler(BenchServerMetrics metrics) {
        return new BenchGameCommandHandler(metrics);
    }
}
