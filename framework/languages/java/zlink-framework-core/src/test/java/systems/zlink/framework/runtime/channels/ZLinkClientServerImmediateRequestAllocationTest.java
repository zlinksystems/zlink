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
                long atomicBooleanAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        AtomicBoolean.class.getName().equals(e.type())
                                                && e.frames().contains(observeFrame));
                System.out.printf(
                        "IMMEDIATE_REQ samples=%d observeImmediateRequest_AtomicBoolean=%d%n",
                        SAMPLES, atomicBooleanAllocs);
                assertEquals(
                        0,
                        atomicBooleanAllocs,
                        "observeImmediateRequest must allocate 0 AtomicBoolean instances");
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
