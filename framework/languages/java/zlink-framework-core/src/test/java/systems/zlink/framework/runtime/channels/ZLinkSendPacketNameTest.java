package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.contracts.messaging.MessageTesting.assertConsumed;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

final class ZLinkSendPacketNameTest {
    private static final String CHANNEL = "send-allocation";
    private static final RoutingId TARGET = RoutingId.from("send-allocation-target");

    @Test
    void constructorNameAndMetadataReachTheEnvelopeAndTheCallIsSingleUse() {
        for (var kind : ZLinkSendAdmissionAllocationTest.Kind.values()) {
            try (var fixture = new ZLinkSendAdmissionAllocationTest.Fixture(kind)) {
                Message payload = Message.from("payload");
                var original = call(fixture, payload, "Selected");
                boolean supportsMetadata = kind != ZLinkSendAdmissionAllocationTest.Kind.ROUTER;
                if (supportsMetadata) {
                    assertSame(original, original.metadata("key", "value"));
                }
                assertTrue(payload.refCount() > 0);
                var admission = new CompletableFuture<Void>();
                fixture.submission = admission;
                var submitted = original.submit();
                assertFalse(submitted.toCompletableFuture().isDone());
                assertSame(payload, fixture.payload);
                assertDuplicate(original);
                assertSame(original, original.metadata("after", "submit"));
                assertDuplicate(original);

                var header = ZLinkChannelEnvelope.decodeHeader(fixture.parts.getFirst(), false);
                assertEquals("Selected", header.messageName());
                // A remote route send carries metadata in the service record, not the envelope.
                var sentMetadata =
                        kind == ZLinkSendAdmissionAllocationTest.Kind.MESH_NODE
                                ? ZLinkApplicationMetadata.values(fixture.wireMetadata)
                                : header.metadata();
                if (supportsMetadata) {
                    assertEquals("value", sentMetadata.get("key"));
                }
                assertFalse(sentMetadata.containsKey("after"));
                admission.complete(null);
                submitted.toCompletableFuture().join();
                assertConsumed(payload);
            }
        }
    }

    @Test
    void routerRejectsMetadataEvenWhenTheModifierReturnValueIsDiscarded() {
        try (var fixture =
                new ZLinkSendAdmissionAllocationTest.Fixture(
                        ZLinkSendAdmissionAllocationTest.Kind.ROUTER)) {
            Message payload = Message.from("payload");
            var original = call(fixture, payload, "Selected");
            original.metadata("key", "value");

            var failure =
                    assertThrows(
                            CompletionException.class,
                            () -> original.submit().toCompletableFuture().join());
            assertInstanceOf(UnsupportedOperationException.class, failure.getCause());
            assertTrue(fixture.parts.isEmpty());
            assertConsumed(payload);
        }
    }

    @Test
    void absentPacketNameKeepsTheBarePayloadAndClosesItOnAdmission() {
        for (var kind : ZLinkSendAdmissionAllocationTest.Kind.values()) {
            try (var fixture = new ZLinkSendAdmissionAllocationTest.Fixture(kind)) {
                Message payload = Message.from("bare");
                call(fixture, payload, null).submit().toCompletableFuture().join();
                assertEquals(1, fixture.parts.size());
                assertSame(payload, fixture.payload);
                assertConsumed(payload);
            }
        }
    }

    @Test
    void namedCallClosesThePayloadWhenAdmissionFails() {
        for (var kind : ZLinkSendAdmissionAllocationTest.Kind.values()) {
            try (var fixture = new ZLinkSendAdmissionAllocationTest.Fixture(kind)) {
                Message payload = Message.from("rejected");
                var rejection = new IllegalStateException("rejected");
                fixture.submission = CompletableFuture.failedFuture(rejection);
                var original = call(fixture, payload, "Original");
                var failure =
                        assertThrows(
                                CompletionException.class,
                                () -> original.submit().toCompletableFuture().join());
                assertSame(rejection, failure.getCause());
                assertConsumed(payload);
                assertDuplicate(original);
            }
        }
    }

    private static ZLinkSendCall call(
            ZLinkSendAdmissionAllocationTest.Fixture fixture, Message payload, String name) {
        return switch (fixture.kind) {
            case CLIENT, MESH_CHANNEL ->
                    new ChannelSendCall(
                            fixture.runtime,
                            CHANNEL,
                            fixture.sockets,
                            ZLinkFrameworkMultipartView.owned(payload),
                            name);
            default ->
                    new RouteSendCall(
                            fixture.runtime,
                            CHANNEL,
                            fixture.sockets,
                            TARGET,
                            ZLinkFrameworkMultipartView.owned(payload),
                            name,
                            ZLinkChannelContentTypeFrame.DEFAULT_CONTENT_TYPE,
                            null);
        };
    }

    private static void assertDuplicate(ZLinkSendCall call) {
        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> call.submit().toCompletableFuture().join());
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
    }
}
