package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataEntry;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.io.IOException;
import java.util.Optional;

final class ZLinkInstanceSpotFrozenRecordTest {
    private static final long SOURCE_GENERATION = 7;
    private static final long REQUEST_ID_HIGH = Long.MIN_VALUE;
    private static final long REQUEST_ID_LOW = 37;
    private static final long REPLY_ROUTE_ID = 41;
    private static final MetadataFrame METADATA =
            MetadataFrame.newBuilder()
                    .addItems(MetadataEntry.newBuilder().setKey("k").setValue("v"))
                    .build();
    private static final byte[] PAYLOAD = {3, 5, 8};

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void acceptedInstanceOperationUsesTheSchemaFormat(boolean request) throws IOException {
        var frozen = encodeAccepted(request);
        var header = frozen.header();
        assertEquals(request, header.hasOperationKind());
        assertEquals(request, header.hasOperationId());
        assertEquals(request, header.hasReplyRoute());
        assertEquals(request, ZLinkServiceFrozenRecordCodec.mayHaveReplyRoute(frozen));
        assertEquals(request ? REQUEST_ID_HIGH : 0, header.getOperationId().getHigh());
        assertEquals(request ? REQUEST_ID_LOW : 0, header.getOperationId().getLow());
        if (request) {
            assertEquals(
                    ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST,
                    header.getOperationKind());
            assertEquals(REPLY_ROUTE_ID, header.getReplyRoute().getCase5().getReplyRouteId());
        }
        assertTrue(header.getBody().hasCase14());
        var body = header.getBody().getCase14();
        assertEquals(SOURCE_GENERATION, body.getSourceNodeGeneration());
        assertEquals(
                request
                        ? ServiceWireV1.InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST
                        : ServiceWireV1.InstanceOperationKind.INSTANCE_OPERATION_KIND_SEND,
                body.getOperationKind());
        assertTrue(body.getRoute().hasCase1());
        var route = body.getRoute().getCase1();
        assertEquals(
                RoutingId.from("target"), RoutingId.from(route.getTargetNodeRid().toByteArray()));
        assertEquals("room", route.getTargetSpotId());
        assertEquals(17, route.getAuthority().getObjectGeneration());
        assertEquals("target-owner", route.getAuthority().getOwnerId());
        assertEquals("store-version", route.getAuthority().getStoreVersion());
        assertTrue(route.getInstanceIntent());
        assertEquals(header.getSerializedSize() + PAYLOAD.length, frozen.size());
        assertArrayEquals(PAYLOAD, frozen.payload());

        var writer = writer();
        writer.writeApplicationState(1, false, new byte[0]);
        writer.writeSavedWork(1, 1, frozen);
        var restored = ZLinkRelocationStreamFixture.decode(writer.finish());
        var record = restored.savedWork().getFirst().frozenRecord();
        assertEquals(frozen, record);
        assertEquals(frozen.hashCode(), record.hashCode());
        var decoded = ZLinkServiceFrozenRecordCodec.decodeSpot(record);
        assertEquals("room", decoded.targetSpotId());
        assertEquals(17, decoded.objectGeneration());
        assertEquals(SOURCE_GENERATION, decoded.sourceNodeGeneration());
        assertEquals(Optional.of("source-room"), decoded.sourceSpotId());
        assertEquals(
                request ? Optional.of(REPLY_ROUTE_ID) : Optional.empty(), decoded.replyRouteId());
        assertEquals(METADATA, decoded.metadataFrame());
        assertArrayEquals(PAYLOAD, decoded.payload());

        var relay =
                zlink.framework.service.v1.ServiceWireV1.ServiceRecord.newBuilder()
                        .setRelocationData(
                                zlink.framework.service.v1.ServiceWireV1.RelocationData.newBuilder()
                                        .setRelocation(
                                                zlink.framework.service.v1.ServiceWireV1
                                                        .RelocationId.newBuilder()
                                                        .setHigh(1)
                                                        .setLow(2))
                                        .setTargetAttemptGeneration(1)
                                        .setCoordinator(
                                                zlink.framework.service.v1.ServiceWireV1
                                                        .RelocationCoordinatorFence.newBuilder()
                                                        .setCoordinatorOwnerId("source-owner")
                                                        .setCoordinatorLeaseGeneration(11)
                                                        .setCoordinatorNodeRid(
                                                                com.google.protobuf.ByteString
                                                                        .copyFrom(
                                                                                RoutingId.from(
                                                                                                "source")
                                                                                        .toBytes()))
                                                        .setCoordinatorNodeGeneration(
                                                                SOURCE_GENERATION)
                                                        .setExpectedAuthorityStoreVersion(
                                                                "store-version"))
                                        .setSenderRole(
                                                zlink.framework.service.v1.ServiceWireV1
                                                        .RelocationRole.RELOCATION_ROLE_SOURCE)
                                        .setObject(
                                                zlink.framework.service.v1.ServiceWireV1
                                                        .RelocationObjectIdentity.newBuilder()
                                                        .setCase3(
                                                                zlink.framework.service.v1
                                                                        .ServiceWireV1
                                                                        .RelocationObjectIdentity
                                                                        .Case3.newBuilder()
                                                                        .setInstanceType("Room")
                                                                        .setSpotId("room")
                                                                        .setObjectGeneration(17)))
                                        .setRecord(frozen.header()))
                        .build();
        var received =
                ZLinkServiceM6AWireCodec.parseHead(java.nio.ByteBuffer.wrap(relay.toByteArray()));
        ZLinkServiceM6AWireCodec.validatePayload(
                received, frozen.payload().length, ServiceWireValidator.NO_CONTEXT);
        assertArrayEquals(relay.toByteArray(), received.toByteArray());
        assertEquals(
                frozen,
                new ZLinkServiceFrozenRecordCodec.WireRecord(
                        received.getRelocationData().getRecord(), frozen.payload().clone()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relocationWriterRejectsAnOperationIdThatDisagreesWithTheInstanceOperation(boolean request)
            throws IOException {
        var frozen = encodeAccepted(request);
        var invalid = frozen.header().toBuilder();
        if (request) invalid.clearOperationId();
        else invalid.setOperationId(ServiceWireV1.OperationId.newBuilder().setLow(1));
        var writer = writer();
        writer.writeApplicationState(1, false, new byte[0]);
        var rejection =
                new ZLinkServiceFrozenRecordCodec.WireRecord(invalid.build(), frozen.payload());
        assertThrows(IllegalArgumentException.class, () -> writer.writeSavedWork(1, 1, rejection));
        assertFalse(frozen.equals(rejection));
    }

    private static ZLinkServiceRelocationEnvelopeCodec.Writer writer() throws IOException {
        return new ZLinkServiceRelocationEnvelopeCodec.Writer(
                ServiceWireV1.RelocationId.newBuilder().setHigh(1).setLow(2).build(),
                ServiceWireV1.RelocationObjectIdentity.newBuilder()
                        .setCase3(
                                ServiceWireV1.RelocationObjectIdentity.Case3.newBuilder()
                                        .setInstanceType("Room")
                                        .setSpotId("room")
                                        .setObjectGeneration(17))
                        .build(),
                0);
    }

    private static ZLinkServiceFrozenRecordCodec.WireRecord encodeAccepted(boolean request) {
        RoutingId sourceRid = RoutingId.from("source");
        var source =
                new ZLinkInternalMeshNode.PeerAuthorityFence(
                        sourceRid, SOURCE_GENERATION, "source-owner", 11);
        var target =
                new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                        RoutingId.from("target"),
                        13,
                        "room",
                        17,
                        "target-owner",
                        19,
                        23,
                        "store-version");
        var operation =
                new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                        target,
                        true,
                        SOURCE_GENERATION,
                        sourceRid,
                        "source-room",
                        request,
                        request ? REQUEST_ID_HIGH : 0,
                        request ? REQUEST_ID_LOW : 0,
                        request ? REPLY_ROUTE_ID : null);
        var payload =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "room-packet", "application/octet-stream", PAYLOAD);
        return ZLinkServiceFrozenRecordCodec.encodeInstanceSpot(
                source, operation, target, METADATA, payload);
    }
}
