package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestOperation;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.messaging.RequestSubmitOperation;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistryTesting;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

final class ZLinkJavaCanonicalPrepareCompletionTest {
    private static final RoutingId LOCAL = RoutingId.from("prepare-source");
    private static final RoutingId REMOTE = RoutingId.from("prepare-target");

    @Test
    void localAdmissionDoesNotWaitForReadyAndUsesTheFinalRegistryReceiver() throws Exception {
        try (var fixture = new Fixture()) {
            var physical = new CompletableFuture<ServiceWireV1.ServiceRecord>();
            fixture.node.setCanonicalRelocationControlHandler(
                    ZLinkJavaRawMeshNodeTesting.prepareHandler(
                            (source, sequence, command) -> {
                                assertEquals(1, fixture.operations.pendingCount());
                                return physical;
                            }));
            var admitted = new CompletableFuture<Void>();
            var reply =
                    fixture.node
                            .requestCanonicalRelocationPrepare(
                                    LOCAL,
                                    ZLinkJavaRawMeshNodeTesting.record(command(40))
                                            .getRelocationPrepare(),
                                    Duration.ofSeconds(2),
                                    admitted,
                                    1)
                            .toCompletableFuture();
            assertTrue(admitted.isDone(), "physical acceptance must precede READY");
            admitted.get(1, TimeUnit.SECONDS);
            assertFalse(reply.isDone());
            assertSame(reply, fixture.pendingReceiver());
            physical.complete(ZLinkJavaRawMeshNodeTesting.record(command(30)));
            assertEquals(
                    systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec.decode(
                                    java.nio.ByteBuffer.wrap(command(30)))
                            .head(),
                    java.nio.ByteBuffer.wrap(reply.get(1, TimeUnit.SECONDS).toByteArray()));
            assertEquals(0, fixture.operations.pendingCount());
        }
    }

    @Test
    void localPendingPrepareUsesTheRequestOwnerDeadline() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.node.setCanonicalRelocationControlHandler(
                    ZLinkJavaRawMeshNodeTesting.prepareHandler(
                            (source, sequence, command) -> new CompletableFuture<>()));
            var admitted = new CompletableFuture<Void>();
            var reply =
                    fixture.node
                            .requestCanonicalRelocationPrepare(
                                    LOCAL,
                                    ZLinkJavaRawMeshNodeTesting.record(command(40))
                                            .getRelocationPrepare(),
                                    Duration.ofMillis(20),
                                    admitted,
                                    1)
                            .toCompletableFuture();
            admitted.get(1, TimeUnit.SECONDS);
            var failure =
                    assertThrows(ExecutionException.class, () -> reply.get(1, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(0, fixture.operations.pendingCount());
        }
    }

    @Test
    void remoteReplyDecodesDirectlyIntoItsSingleRegisteredReceiver() throws Exception {
        try (var fixture = new Fixture(true)) {
            assertTrue(fixture.node.observePeerRoute(REMOTE).ready());
            var admitted = new CompletableFuture<Void>();
            var reply =
                    fixture.node
                            .requestCanonicalRelocationPrepare(
                                    REMOTE,
                                    ZLinkJavaRawMeshNodeTesting.record(command(40))
                                            .getRelocationPrepare(),
                                    Duration.ofSeconds(2),
                                    admitted,
                                    1)
                            .toCompletableFuture();
            reply.whenComplete(
                    (value, failure) -> {
                        if (failure != null) fixture.submitted.completeExceptionally(failure);
                    });
            fixture.submitted.get(1, TimeUnit.SECONDS);
            admitted.get(1, TimeUnit.SECONDS);
            assertSame(
                    reply,
                    fixture.pendingReceiver(),
                    "canonical decode must use the registered typed receiver");
            assertEquals(1, fixture.operations.pendingCount());
            var payload = Message.from(command(30));
            fixture.physicalReply.complete(List.of(payload));
            assertEquals(
                    systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec.decode(
                                    java.nio.ByteBuffer.wrap(command(30)))
                            .head(),
                    java.nio.ByteBuffer.wrap(reply.get(1, TimeUnit.SECONDS).toByteArray()));
            assertTrue(payload.empty());
            assertEquals(0, fixture.operations.pendingCount());
        }
    }

    @Test
    void topologyDisconnectPublishesAdmissionBeforeTheNextRequest() throws Exception {
        try (var fixture = new Fixture(true)) {
            assertTrue(fixture.node.observePeerRoute(REMOTE).ready());
            assertTrue(fixture.topology.disconnect(REMOTE, "1"));
            assertFalse(
                    fixture.node.observePeerRoute(REMOTE).ready(),
                    "the single observation must include the topology disconnect");
            var admitted = new CompletableFuture<Void>();
            var reply =
                    fixture.node
                            .requestCanonicalRelocationPrepare(
                                    REMOTE,
                                    ZLinkJavaRawMeshNodeTesting.record(command(40))
                                            .getRelocationPrepare(),
                                    Duration.ofMillis(20),
                                    admitted,
                                    1)
                            .toCompletableFuture();
            var failure =
                    assertThrows(ExecutionException.class, () -> reply.get(1, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertFalse(
                    fixture.submitted.isDone(),
                    "a stale projection must never authorize native submission");
            assertEquals(0, fixture.operations.pendingCount());
        }
    }

    private static final class Fixture implements AutoCloseable {
        final List<Message> requestParts = new ArrayList<>();
        final CompletableFuture<List<Message>> physicalReply = new CompletableFuture<>();
        final CompletableFuture<Void> submitted = new CompletableFuture<>();
        final Context context;
        final RouterSocket router;
        final ZLinkJavaRawMeshNode node;
        final ZLinkServiceOperationRegistry operations;
        final ZLinkServiceTopologyRegistry topology;

        Fixture() throws Exception {
            this(false);
        }

        Fixture(boolean remote) throws Exception {
            RequestSubmission submission =
                    (RequestSubmission)
                            Proxy.newProxyInstance(
                                    RequestSubmission.class.getClassLoader(),
                                    new Class<?>[] {RequestSubmission.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "result" -> SubmitResult.OK;
                                                case "reply" -> physicalReply;
                                                default -> throw new AssertionError(method);
                                            });
            RequestSubmitOperation operation =
                    (RequestSubmitOperation)
                            Proxy.newProxyInstance(
                                    RequestSubmitOperation.class.getClassLoader(),
                                    new Class<?>[] {RequestSubmitOperation.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("message")) {
                                            requestParts.add((Message) args[0]);
                                            return proxy;
                                        }
                                        if (method.getName().equals("timeout")) return proxy;
                                        if (method.getName().equals("submit")) {
                                            Message.closeAll(requestParts);
                                            submitted.complete(null);
                                            return submission;
                                        }
                                        throw new AssertionError(method);
                                    });
            RequestOperation request = message -> operation.message(message);
            router =
                    (RouterSocket)
                            Proxy.newProxyInstance(
                                    RouterSocket.class.getClassLoader(),
                                    new Class<?>[] {RouterSocket.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "hashCode" -> System.identityHashCode(proxy);
                                                case "equals" -> proxy == args[0];
                                                case "setRoutingId", "close" -> null;
                                                case "request" -> request;
                                                default -> throw new AssertionError(method);
                                            });
            context =
                    (Context)
                            Proxy.newProxyInstance(
                                    Context.class.getClassLoader(),
                                    new Class<?>[] {Context.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("createRouterSocket"))
                                            return router;
                                        throw new AssertionError(method);
                                    });
            var port = new ZLinkJavaRawServicePort(context);
            topology = new ZLinkServiceTopologyRegistry(descriptor(LOCAL), port.stateLane());
            if (remote) {
                port.openRouter(LOCAL);
                topology.admit(descriptor(REMOTE), "1", ServiceRecord.ADMIT_FIELD_NUMBER);
            }
            node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "prepare-completion",
                            port,
                            remote ? router : null,
                            null,
                            remote ? topology : null,
                            remote ? Map.of(REMOTE, 1L) : Map.of(),
                            Runnable::run);
            node.setRoutingId(LOCAL);
            operations = node.operationRegistry();
        }

        Object pendingReceiver() {
            assertEquals(1, operations.pendingCount());
            return ZLinkServiceOperationRegistryTesting.pendingReceiver(operations);
        }

        @Override
        public void close() {
            node.close();
        }
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
        return new ZLinkServiceNodeDescriptor(
                "prepare-completion",
                rid,
                1,
                1,
                "inproc://" + rid,
                List.of(),
                ZLinkServiceNodeDescriptor.State.SERVING,
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                1,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                1,
                1,
                0,
                0,
                0);
    }

    private static byte[] command(int command) throws Exception {
        var file = ZLinkWireFiles.golden("relocation-control-v2.json");
        for (var entry : new ObjectMapper().readTree(Files.readString(file)).path("canonical")) {
            byte[] head = HexFormat.of().parseHex(entry.path("framesHex").get(0).asText());
            if (ServiceWireV1.ServiceRecord.parseFrom(head).getCommandCase().getNumber() == command)
                return systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(head);
        }
        throw new IllegalStateException("canonical relocation command was not found: " + command);
    }
}
