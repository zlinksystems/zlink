/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.client;

import com.google.protobuf.UnsafeByteOperations;

import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import systems.zlink.bench.withgrpc.proto.BenchPayload;
import systems.zlink.bench.withgrpc.shared.BenchContract;
import systems.zlink.bench.withgrpc.shared.BenchGamePayload;
import systems.zlink.bench.withgrpc.shared.BenchMetricHeader;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.codecs.protobuf.ZLinkProtobufCodec;
import systems.zlink.framework.spring.EnableZLinkFramework;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;

import java.time.Duration;

/**
 * {@code zlink-framework-java} client: RouteMesh messaging to an explicit node RID.
 *
 * <p>spec section 8.1: {@code zlink-framework-core} through its public host, the Spring Boot
 * starter, with the protobuf codec from {@code zlink-framework-codec-protobuf}. No internal package
 * is used (G4). The host is stood up once, outside every measured window.
 */
public final class FrameworkStack implements AutoCloseable {
    private static final RoutingId SERVER = RoutingId.from(BenchContract.SERVER_ROUTING_ID);

    private final ConfigurableApplicationContext context;
    private final ZLinkRouteClient route;
    private final int runId;
    private final Duration timeout;
    private final boolean json;

    private FrameworkStack(
            ConfigurableApplicationContext context,
            ZLinkRouteClient route,
            int runId,
            Duration timeout,
            boolean json) {
        this.context = context;
        this.route = route;
        this.runId = runId;
        this.timeout = timeout;
        this.json = json;
    }

    public static FrameworkStack create(BenchOptions options) {
        return create(options, false);
    }

    public static FrameworkStack createJson(BenchOptions options) {
        return create(options, true);
    }

    private static FrameworkStack create(BenchOptions options, boolean json) {
        ConfigurableApplicationContext context =
                new SpringApplicationBuilder(
                                json
                                        ? BenchClientJsonFrameworkApp.class
                                        : BenchClientFrameworkApp.class)
                        .web(WebApplicationType.NONE)
                        .bannerMode(org.springframework.boot.Banner.Mode.OFF)
                        .initializers(
                                applicationContext ->
                                        applicationContext
                                                .getBeanFactory()
                                                .registerSingleton(
                                                        "benchPeerEndpoint",
                                                        new PeerEndpoint(options.targetEndpoint)))
                        .run();
        ZLinkRouteClient route = context.getBean(ZLinkRouteClient.class);
        return new FrameworkStack(
                context, route, options.runId, Duration.ofMillis(options.requestTimeoutMs), json);
    }

    public BenchRequestOperation request() {
        return (payloadSize, phase, sequence) -> {
            if (json) {
                BenchGamePayload message = gamePayload(payloadSize, phase, sequence);
                var submitted =
                        route.requestToNode(BenchContract.MESH_NAME, SERVER, message)
                                .timeout(timeout)
                                .submit(BenchGamePayload.class);
                var replyCompletion =
                        submitted
                                .toCompletableFuture()
                                .thenAccept(
                                        reply -> {
                                            if (reply == null
                                                    || !expected(reply, phase, sequence)) {
                                                throw new IllegalStateException(
                                                        "framework JSON reply stamp mismatch");
                                            }
                                        });
                return new BenchRequestOperation.Submission(
                        submitted.admitted().toCompletableFuture(), replyCompletion);
            }
            BenchPayload message = payload(payloadSize, phase, sequence);
            var submitted =
                    route.requestToNode(BenchContract.MESH_NAME, SERVER, message)
                            .timeout(timeout)
                            .submit(BenchPayload.class);
            var replyCompletion =
                    submitted
                            .toCompletableFuture()
                            .thenAccept(
                                    reply -> {
                                        BenchMetricHeader.Decoded decoded =
                                                reply == null
                                                        ? null
                                                        : BenchMetricHeader.decode(
                                                                reply.getBody()
                                                                        .asReadOnlyByteBuffer());
                                        if (!BenchMetricHeader.isExpected(
                                                decoded, runId, phase, payloadSize, sequence)) {
                                            throw new IllegalStateException(
                                                    "framework reply header mismatch");
                                        }
                                    });
            return new BenchRequestOperation.Submission(
                    submitted.admitted().toCompletableFuture(), replyCompletion);
        };
    }

    public BenchOperation send() {
        return (payloadSize, phase, sequence) -> {
            if (json) {
                BenchGamePayload message = gamePayload(payloadSize, phase, sequence);
                return route.sendToNode(BenchContract.MESH_NAME, SERVER, message)
                        .submit()
                        .toCompletableFuture()
                        .thenApply(ignored -> (Void) null);
            }
            BenchPayload message = payload(payloadSize, phase, sequence);
            return route.sendToNode(BenchContract.MESH_NAME, SERVER, message)
                    .submit()
                    .toCompletableFuture()
                    .thenApply(ignored -> (Void) null);
        };
    }

    private BenchPayload payload(int payloadSize, byte phase, long sequence) {
        return BenchPayload.newBuilder()
                .setBody(
                        UnsafeByteOperations.unsafeWrap(
                                BenchMetricHeader.createPayload(
                                        payloadSize, runId, phase, sequence)))
                .build();
    }

    private BenchGamePayload gamePayload(int payloadSize, byte phase, long sequence) {
        return BenchGamePayload.create(
                payloadSize, Integer.toUnsignedLong(runId), phase, sequence, BenchGamePayload.timestampNow());
    }

    private boolean expected(BenchGamePayload payload, byte phase, long sequence) {
        return payload.hasExpectedStamp(Integer.toUnsignedLong(runId), phase, sequence);
    }

    @Override
    public void close() {
        context.close();
    }

    public record PeerEndpoint(String value) {}

    @EnableZLinkFramework
    @SpringBootConfiguration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    public static class BenchClientFrameworkApp {
        @Bean
        ZLinkFrameworkConfigurer benchClientFramework(PeerEndpoint endpoint) {
            return options -> {
                options.codecs().use(ZLinkProtobufCodec.defaultCodec());
                if (System.getenv("BENCH_FLOW_TRACE") != null) {
                    options.configureDispatch()
                            .messageFlow(
                                    systems.zlink.framework.configuration.ZLinkMessageFlowLogMode
                                            .NORMAL);
                }
                var mesh =
                        options.addRouteMesh(BenchContract.MESH_NAME)
                                .listen("tcp://127.0.0.1:0")
                                .setRoutingId(RoutingId.from(BenchContract.CLIENT_ROUTING_ID));
                mesh.channelName(BenchContract.CHANNEL_NAME).client();
                // spec section 3: manual endpoint connection, no location store.
                mesh.peerConnections().connect(SERVER, endpoint.value());
            };
        }
    }

    @EnableZLinkFramework
    @SpringBootConfiguration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    public static class BenchClientJsonFrameworkApp {
        @Bean
        ZLinkFrameworkConfigurer benchClientFramework(PeerEndpoint endpoint) {
            return options -> {
                if (System.getenv("BENCH_FLOW_TRACE") != null) {
                    options.configureDispatch()
                            .messageFlow(
                                    systems.zlink.framework.configuration.ZLinkMessageFlowLogMode
                                            .NORMAL);
                }
                var mesh =
                        options.addRouteMesh(BenchContract.MESH_NAME)
                                .listen("tcp://127.0.0.1:0")
                                .setRoutingId(RoutingId.from(BenchContract.CLIENT_ROUTING_ID));
                mesh.channelName(BenchContract.CHANNEL_NAME).client();
                mesh.peerConnections().connect(SERVER, endpoint.value());
            };
        }
    }
}
