package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

final class ZLinkActorJoinRecoveryCodecTest {
    @Test
    void encodingMatchesFrozenNodeAndCppVectorByteForByte() throws Exception {
        UUID handoff = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        var recovery =
                recovery(
                        "application/json", "[]".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var encoded = ZLinkActorJoinRecoveryCodec.encodeSavedWork(recovery);
        var golden = goldenCase(0);
        var goldenHeader = ServiceWireV1.RelocationRecordHeader.parseFrom(golden[0]);
        var savedWork = goldenHeader.getSavedWork().toBuilder().setRecord(encoded.header());
        assertArrayEquals(
                golden[0], goldenHeader.toBuilder().setSavedWork(savedWork).build().toByteArray());
        assertArrayEquals(golden[1], encoded.payload());
        var decoded = decode(encoded);
        assertTrue(decoded.completionRequested());
        var withoutCompletion = goldenCase(1);
        var noCompletion =
                decode(
                        new ZLinkServiceFrozenRecordCodec.WireRecord(
                                ServiceWireV1.RelocationRecordHeader.parseFrom(withoutCompletion[0])
                                        .getSavedWork()
                                        .getRecord(),
                                withoutCompletion[1]));
        assertFalse(noCompletion.completionRequested());
        assertEquals(decoded.operationId(), noCompletion.operationId());
        assertEquals(handoff, decoded.relocationId());
        assertEquals("source-spot", decoded.sourceSpotId());
        assertEquals(RoutingId.from("src"), decoded.sourceNodeRid());
        assertEquals(11, decoded.actorAuthorityOwnerGeneration());
        assertEquals(12, decoded.targetAuthorityOwnerGeneration());
        assertEquals(29, decoded.targetSpotAuthorityOwnerGeneration());
        assertEquals(new ZLinkActorJoinOperationId(31, 37), decoded.operationId());
        assertArrayEquals(
                "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8), decoded.request());
        assertArrayEquals("[]".getBytes(java.nio.charset.StandardCharsets.UTF_8), decoded.reply());
    }

    @Test
    void emptyApplicationReplyPreservesAbsentMetadataThroughRecovery() {
        var recovery = recovery(null, new byte[0]);
        var decoded = decode(ZLinkActorJoinRecoveryCodec.encodeSavedWork(recovery));
        assertNull(decoded.replyContentType());
        assertEquals(recovery.operationId(), decoded.operationId());
        assertArrayEquals(new byte[0], decoded.reply());
    }

    @Test
    void typedApplicationReplyPreservesProfileThroughRecovery() {
        var recovery =
                recovery(
                        "application/x-zlink-multipart",
                        "[]".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var decoded = decode(ZLinkActorJoinRecoveryCodec.encodeSavedWork(recovery));
        assertEquals(recovery.replyContentType(), decoded.replyContentType());
        assertArrayEquals(recovery.reply(), decoded.reply());
    }

    @Test
    void entryLifecycleGenerationPreservesMaximumIssuedValueThroughRecovery() {
        var recovery = recovery(null, new byte[0], Long.MAX_VALUE, Long.MAX_VALUE);
        var decoded = decode(ZLinkActorJoinRecoveryCodec.encodeSavedWork(recovery));
        assertEquals(Long.MAX_VALUE, decoded.targetSpotGeneration());
        assertEquals(Long.MAX_VALUE, decoded.targetSpotAuthorityOwnerGeneration());
    }

    @Test
    void entryRelocationProfilesPreserveMaximumDescriptorLifecycleGeneration() {
        UUID relocationId = UUID.randomUUID();
        var node = RoutingId.from("entry-target");
        var goal =
                new ZLinkActorJoinRelocationPort.Goal(
                        relocationId,
                        new ZLinkActorJoinOperationId(1, 2),
                        new ZLinkBackendActorRef(RoutingId.from("source"), "actor", 1),
                        "mesh-source",
                        "player",
                        "entry",
                        Long.MAX_VALUE,
                        node,
                        Long.MAX_VALUE,
                        Long.MAX_VALUE,
                        1,
                        new byte[0],
                        null,
                        0,
                        "application/json",
                        new byte[0],
                        null,
                        false);
        assertEquals(Long.MAX_VALUE, goal.targetSpotGeneration());
        var admission =
                new ZLinkActorJoinRelocationPort.CanonicalAdmission(
                        relocationId,
                        "actor",
                        "player",
                        1,
                        RoutingId.from("source"),
                        1,
                        1,
                        1,
                        "entry",
                        Long.MAX_VALUE,
                        node,
                        Long.MAX_VALUE,
                        Long.MAX_VALUE,
                        1,
                        new Object(),
                        actor -> CompletableFuture.completedFuture(null),
                        "application/json",
                        new byte[0],
                        Instant.EPOCH);
        assertEquals(Long.MAX_VALUE, admission.targetSpotAuthorityOwnerGeneration());
    }

    @Test
    void generatedValidatorRejectsHighBitInEntryTargetFence() {
        var fence =
                ServiceWireV1.SpotRouteFence.newBuilder()
                        .setSpotId("entry")
                        .setSpotObjectGeneration(Long.MAX_VALUE)
                        .setTargetNodeRid(ByteString.copyFromUtf8("entry-target"))
                        .setTargetNodeGeneration(Long.MAX_VALUE)
                        .setExpectedAuthorityOwnerGeneration(Long.MAX_VALUE)
                        .setExpectedOwnerLeaseGeneration(1)
                        .build();

        assertNull(ServiceWireValidator.validate(fence));
        var objectGenerationError =
                ServiceWireValidator.validate(
                        fence.toBuilder().setSpotObjectGeneration(Long.MIN_VALUE).build());
        assertNotNull(objectGenerationError);
        assertEquals("nonzero-u64", objectGenerationError.rule());
        assertEquals("spotObjectGeneration", objectGenerationError.field());
        var authorityGenerationError =
                ServiceWireValidator.validate(
                        fence.toBuilder()
                                .setExpectedAuthorityOwnerGeneration(Long.MIN_VALUE)
                                .build());
        assertNotNull(authorityGenerationError);
        assertEquals("nonzero-u64", authorityGenerationError.rule());
        assertEquals("expectedAuthorityOwnerGeneration", authorityGenerationError.field());
    }

    @Test
    void missingEntryTargetFenceIsRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkActorJoinRecoveryCodec.encodeSavedWork(
                                recovery(null, new byte[0], 0, 29)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkActorJoinRecoveryCodec.encodeSavedWork(
                                recovery(null, new byte[0], 23, 0)));
    }

    static byte[][] goldenCase(int index) throws java.io.IOException {
        var file = ZLinkWireFiles.golden("zljr-v2.json");
        var frames =
                new ObjectMapper()
                        .readTree(java.nio.file.Files.readString(file))
                        .path("canonical")
                        .get(index)
                        .path("framesHex");
        return new byte[][] {
            HexFormat.of().parseHex(frames.get(0).asText()),
            HexFormat.of().parseHex(frames.get(1).asText())
        };
    }

    static ZLinkActorJoinRecoveryCodec.Recovery decode(
            ZLinkServiceFrozenRecordCodec.WireRecord record) {
        var header =
                ServiceWireV1.RelocationRecordHeader.newBuilder()
                        .setSavedWork(
                                ServiceWireV1.SavedWorkEntry.newBuilder()
                                        .setParticipantId(1)
                                        .setOrder(1)
                                        .setRecord(record.header()))
                        .setPayloadLength(record.payload().length)
                        .build();
        var recovery =
                new java.util.concurrent.atomic.AtomicReference<
                        ZLinkActorJoinRecoveryCodec.Recovery>();
        var error =
                RelocationStreamValidator.validateRecordPayload(
                        header,
                        record.payload(),
                        0,
                        record.payload().length,
                        ServiceWireValidator.ValidatorContext.EMPTY,
                        (parsed, bytes, offset, length, attachment) ->
                                recovery.set(
                                        ZLinkActorJoinRecoveryCodec.projectSavedWork(
                                                parsed.getSavedWork().getRecord(), attachment)));
        if (error != null) throw new IllegalArgumentException(error.rule() + " " + error.field());
        return recovery.get();
    }

    private static ZLinkActorJoinRecoveryCodec.Recovery recovery(
            String replyContentType, byte[] reply) {
        return recovery(replyContentType, reply, 23, 29);
    }

    private static ZLinkActorJoinRecoveryCodec.Recovery recovery(
            String replyContentType,
            byte[] reply,
            long targetSpotGeneration,
            long targetSpotAuthorityOwnerGeneration) {
        return new ZLinkActorJoinRecoveryCodec.Recovery(
                "actor-a",
                "sample.Actor",
                UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"),
                "source-spot",
                RoutingId.from("src"),
                7,
                11,
                13,
                17,
                ZLinkActorJoinRecoveryCodec.SNAPSHOT_CONTENT_TYPE,
                "application/json",
                "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                "target-spot",
                RoutingId.from("dst"),
                19,
                targetSpotGeneration,
                12,
                targetSpotAuthorityOwnerGeneration,
                new ZLinkActorJoinRecoveryCodec.Coordinator(
                        "owner-a", 17, RoutingId.from("src"), 13, "store-v1"),
                new ZLinkActorJoinOperationId(31, 37),
                replyContentType,
                reply,
                true);
    }
}
