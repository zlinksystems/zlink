/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.frameworkserver;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.Bean;

import systems.zlink.bench.withgrpc.shared.Args;
import systems.zlink.bench.withgrpc.shared.BenchContract;
import systems.zlink.bench.withgrpc.shared.BenchGamePayload;
import systems.zlink.bench.withgrpc.shared.BenchServerMetrics;
import systems.zlink.bench.withgrpc.shared.BenchStatsServer;
import systems.zlink.bench.withgrpc.shared.MeasurementTiming;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.configuration.ZLinkUnhandledDispatchAction;
import systems.zlink.framework.spring.EnableZLinkFramework;
import systems.zlink.framework.spring.ZLinkFrameworkConfigurer;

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
                                            : "builtin-protobuf")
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
