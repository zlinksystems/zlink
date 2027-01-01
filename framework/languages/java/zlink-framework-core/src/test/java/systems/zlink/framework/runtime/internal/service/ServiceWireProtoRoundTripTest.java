package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.IOException;
import java.util.HexFormat;

final class ServiceWireProtoRoundTripTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int JOIN =
            ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_JOIN.getNumber();

    @Test
    void actorJoinAcceptedAtRelocationChunkLimitBound() throws Exception {
        byte[] head =
                golden(
                        "actor-join-reply-v2.json",
                        "canonical",
                        "actorJoinAcceptedAtRelocationChunkLimitBound");
        var record = ServiceWireV1.ServiceRecord.parseFrom(head);
        var context =
                new ServiceWireValidator.ValidatorContext(
                        0, false, 0, JOIN, ServiceWireValidator.NO_CONTEXT);
        assertNull(ServiceWireValidator.validate(record, context));
        var reply = record.getReply();
        var join = reply.getTail().getCase2().getJoin();
        var accepted = join.getCase1();
        assertEquals(Long.MAX_VALUE, reply.getCorrelation());
        assertEquals(
                ServiceWireValidator.BOUNDS.relocationChunkBytes,
                accepted.getReceiveChunkLimitBytes());
        assertArrayEquals(head, record.toByteArray());
    }

    @Test
    void boundedApplicationVersionAcceptsMaximumAndRejectsNegative() throws Exception {
        byte[] good =
                golden(
                        "protobuf-operation-boundaries-v2.json",
                        "canonical",
                        "boundary-integer-accept");
        var accepted = ServiceWireV1.DescriptorExtension.parseFrom(good);
        assertEquals(Long.MAX_VALUE, accepted.getApplicationVersion());
        assertNull(ServiceWireValidator.validate(accepted));
        assertArrayEquals(good, accepted.toByteArray());

        byte[] bad =
                golden(
                        "protobuf-operation-boundaries-v2.json",
                        "reject",
                        "boundary-integer-reject");
        var rejected = ServiceWireV1.DescriptorExtension.parseFrom(bad);
        assertEquals(-1L, rejected.getApplicationVersion());
        assertEquals(
                new ServiceWireValidator.ValidationError(
                        "application-version", "applicationVersion"),
                ServiceWireValidator.validate(rejected));
    }

    @Test
    void actorRequestRetainsItsDeadline() throws Exception {
        byte[] head = golden("stateful-message-v2.json", "canonical", "actorRequest-deadline");
        var record = ServiceWireV1.ServiceRecord.parseFrom(head);
        assertEquals(1_735_689_600_000L, record.getActorRequest().getDeadlineUnixMs());
        assertArrayEquals(head, record.toByteArray());
    }

    @Test
    void operationIdRetainsBothUnsignedHalves() throws Exception {
        var record =
                ServiceWireV1.ServiceRecord.parseFrom(
                        golden("stateful-message-v2.json", "canonical", "actorSend-plain"));
        var actor = record.getActorSend().toBuilder();
        actor.getOperationBuilder().setHigh(Long.MIN_VALUE).setLow(-1L);
        byte[] head = record.toBuilder().setActorSend(actor).build().toByteArray();
        var decoded = ServiceWireV1.ServiceRecord.parseFrom(head);
        var context =
                new ServiceWireValidator.ValidatorContext(
                        2,
                        false,
                        0,
                        ServiceWireValidator.NO_CONTEXT,
                        ServiceWireValidator.NO_CONTEXT);
        assertNull(ServiceWireValidator.validate(decoded, context));
        assertEquals(Long.MIN_VALUE, decoded.getActorSend().getOperation().getHigh());
        assertEquals(-1L, decoded.getActorSend().getOperation().getLow());
        assertArrayEquals(head, decoded.toByteArray());
    }

    @Test
    void runtimeCreationTerminalUsesV2StoreBytes() throws Exception {
        final String fixture = "creation-operation-terminal-v2.json";
        var codec = new ZLinkServiceM6BWireCodec();
        var target = RoutingId.from("target");
        for (String caseName :
                new String[] {
                    "creationTerminalEmpty",
                    "creationTerminalWithInlinePayload",
                    "rejectedNamesItsObject",
                    "rejectedWithInlinePayload"
                }) {
            byte[] encoded = golden(fixture, "canonical", caseName);
            var value = codec.decodeCreationOperationTerminal(encoded, "game", target);
            assertEquals("actor-a", value.creation().actor().actorId());
            assertEquals(1L, value.creation().actor().objectGeneration());
            assertArrayEquals(encoded, codec.encodeCreationOperationTerminal(value));
        }
        for (String caseName :
                new String[] {
                    "rejectedWithoutObject", "rejectedWithoutGeneration", "legacyV1VersionByte"
                }) {
            byte[] bad = golden(fixture, "reject", caseName);
            var error =
                    assertThrows(
                            systems.zlink.framework.errors.ZLinkFrameworkException.class,
                            () -> codec.decodeCreationOperationTerminal(bad, "game", target));
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST, error.kind());
        }
    }

    private static byte[] golden(String name, String disposition, String caseName)
            throws IOException {
        JsonNode rows = JSON.readTree(ZLinkWireFiles.golden(name).toFile()).required(disposition);
        for (JsonNode row : rows) {
            if (caseName.equals(row.required("name").asText())) {
                return HexFormat.of().parseHex(row.required("framesHex").get(0).asText());
            }
        }
        throw new AssertionError("missing golden " + caseName);
    }
}
