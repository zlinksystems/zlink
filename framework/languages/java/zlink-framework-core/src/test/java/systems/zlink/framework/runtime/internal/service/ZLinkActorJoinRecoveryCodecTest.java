package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.*;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

final class ZLinkActorJoinRecoveryCodecTest {
    private static final String NODE_ZLJR_FROZEN_HEX =
            "0101001f06373337323633000000000000000d076f776e65722d610000000000000011000000000000000000000000000000"
                    + "00000000000000000100000767225f5f7a6c696e6b2e6163746f722e726f757465645f6a6f696e2e7265636f766572793161"
                    + "70706c69636174696f6e2f782d7a6c696e6b2d6163746f722d726f757465642d6a6f696e2d7265636f766572792d76310000"
                    + "070e5a4c4a5201000006f900000002000000027b2252657175657374223a7b224163746f724964223a226163746f722d6122"
                    + "2c224163746f7254797065223a2273616d706c652e4163746f72222c2248616e646f66664964223a22303031313232333334"
                    + "3435353636373738383939616162626363646465656666222c22426f756e6453657373696f6e4e6f6465526964223a6e756c"
                    + "6c2c22426f756e6453657373696f6e526964223a6e756c6c2c2252656c6f636174696f6e436f6e74656e7454797065223a22"
                    + "6170706c69636174696f6e2f766e642e7a6c696e6b2e6163746f722d72656c6f636174696f6e2e736e617073686f74222c22"
                    + "52656c6f636174696f6e5265666572656e6365223a2270656e64696e67222c2252656c6f636174696f6e436865636b73756d"
                    + "437263333263223a302c2252656c6f636174696f6e4167677265676174654964223a2230303131323233332d343435352d36"
                    + "3637372d383839392d616162626363646465656666222c2252656c6f636174696f6e41676772656761746547656e65726174"
                    + "696f6e223a312c2252656c6f636174696f6e496e76656e746f7279446967657374223a224141414141414141414141414141"
                    + "41414141414141414141414141414141414141414141414141414141413d222c2252657175657374436f6e74656e74547970"
                    + "65223a226170706c69636174696f6e2f6a736f6e222c2252657175657374223a22222c2248616e646f66664672616d657322"
                    + "3a5b5d2c22536f7572636553706f744964223a22736f757263652d73706f74222c22536f757263654e6f6465526964223a22"
                    + "63334a6a222c224163746f7247656e65726174696f6e223a372c224163746f72417574686f726974794f776e657247656e65"
                    + "726174696f6e223a31312c22426f756e6453657373696f6e42696e64696e67546f6b656e223a6e756c6c2c22426f756e6453"
                    + "657373696f6e42696e64696e6747656e65726174696f6e223a302c22426f756e6453657373696f6e4f626a65637447656e65"
                    + "726174696f6e223a302c22426f756e6453657373696f6e417574686f726974794f776e657247656e65726174696f6e223a30"
                    + "2c22426f756e6453657373696f6e4d6573684e616d65223a6e756c6c2c22426f756e6453657373696f6e5461726765744e6f"
                    + "646547656e65726174696f6e223a302c22426f756e6453657373696f6e4f776e65724c6561736547656e65726174696f6e22"
                    + "3a302c22426f756e6453657373696f6e4f776e65724e6f646547656e65726174696f6e223a302c22426f756e645365737369"
                    + "6f6e4163636570746564486967685761746572223a302c22426f756e6453657373696f6e53657373696f6e4f776e65724964"
                    + "223a6e756c6c2c22426f756e6453657373696f6e53657373696f6e4f776e65724c6561736547656e65726174696f6e223a30"
                    + "2c225265736572766174696f6e546f6b656e223a223030313132323333343435353636373738383939616162626363646465"
                    + "656666222c2252657365727665645061796c6f61644279746573223a38333935313631382c225461726765744e6f64655269"
                    + "64223a225a484e30222c225461726765744e6f646547656e65726174696f6e223a31392c2254617267657453706f7447656e"
                    + "65726174696f6e223a32332c22546172676574417574686f726974794f776e657247656e65726174696f6e223a31322c2254"
                    + "617267657453706f74417574686f726974794f776e657247656e65726174696f6e223a32392c2252656c6f636174696f6e43"
                    + "6f6f7264696e61746f724f776e65724964223a226f776e65722d61222c2252656c6f636174696f6e436f6f7264696e61746f"
                    + "724c6561736547656e65726174696f6e223a31372c2252656c6f636174696f6e436f6f7264696e61746f724e6f6465526964"
                    + "223a2263334a6a222c2252656c6f636174696f6e436f6f7264696e61746f724e6f646547656e65726174696f6e223a31332c"
                    + "2252656c6f636174696f6e436f6f7264696e61746f724578706563746564417574686f7269747953746f726556657273696f"
                    + "6e223a2273746f72652d7631222c224163746f724e6f646547656e65726174696f6e223a31332c2245787065637465644f77"
                    + "6e65724c6561736547656e65726174696f6e223a31377d2c2254617267657453706f744964223a227461726765742d73706f"
                    + "74222c225461726765744e6f6465526964223a225a484e30222c225461726765744e6f646547656e65726174696f6e223a31"
                    + "392c2254617267657453706f7447656e65726174696f6e223a32332c22546172676574417574686f726974794f776e657247"
                    + "656e65726174696f6e223a31322c224f7065726174696f6e496448696768223a33312c224f7065726174696f6e49644c6f77"
                    + "223a33372c225265706c79436f6e74656e7454797065223a226170706c69636174696f6e2f6a736f6e222c225265706c7922"
                    + "3a22227d7b7d5b5d";

    @Test
    void encodingMatchesFrozenNodeAndCppVectorByteForByte() {
        UUID handoff = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        var recovery =
                recovery(
                        "application/json", "[]".getBytes(java.nio.charset.StandardCharsets.UTF_8));

        byte[] encoded = ZLinkActorJoinRecoveryCodec.encodeSavedWork(recovery);

        assertEquals(NODE_ZLJR_FROZEN_HEX, HexFormat.of().formatHex(encoded));
        var decoded = ZLinkActorJoinRecoveryCodec.decodeSavedWork(encoded).orElseThrow();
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
        var decoded =
                ZLinkActorJoinRecoveryCodec.decodeSavedWork(
                                ZLinkActorJoinRecoveryCodec.encodeSavedWork(recovery))
                        .orElseThrow();
        assertNull(decoded.replyContentType());
        assertEquals(recovery.operationId(), decoded.operationId());
        assertArrayEquals(new byte[0], decoded.reply());
    }

    @Test
    void typedApplicationReplyPreservesProfileThroughRecovery() {
        var recovery =
                recovery(
                        systems.zlink.framework.runtime.protocol.ServiceWireConstants
                                .FRAMEWORK_MULTIPART_CONTENT_TYPE,
                        "[]".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var decoded =
                ZLinkActorJoinRecoveryCodec.decodeSavedWork(
                                ZLinkActorJoinRecoveryCodec.encodeSavedWork(recovery))
                        .orElseThrow();
        assertEquals(recovery.replyContentType(), decoded.replyContentType());
        assertArrayEquals(recovery.reply(), decoded.reply());
    }

    @Test
    void entryLifecycleGenerationPreservesMaximumIssuedValueThroughRecovery() {
        var recovery = recovery(null, new byte[0], Long.MAX_VALUE, Long.MAX_VALUE);
        var decoded =
                ZLinkActorJoinRecoveryCodec.decodeSavedWork(
                                ZLinkActorJoinRecoveryCodec.encodeSavedWork(recovery))
                        .orElseThrow();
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
                        null);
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
        var fence = ServiceWireV1.SpotRouteFence.newBuilder()
                .setSpotId("entry")
                .setSpotObjectGeneration(Long.MAX_VALUE)
                .setTargetNodeRid(ByteString.copyFromUtf8("entry-target"))
                .setTargetNodeGeneration(Long.MAX_VALUE)
                .setExpectedAuthorityOwnerGeneration(Long.MAX_VALUE)
                .setExpectedOwnerLeaseGeneration(1)
                .build();

        assertNull(ServiceWireValidator.validate(fence));
        var objectGenerationError = ServiceWireValidator.validate(fence.toBuilder()
                .setSpotObjectGeneration(Long.MIN_VALUE)
                .build());
        assertNotNull(objectGenerationError);
        assertEquals("nonzero-u64", objectGenerationError.rule());
        assertEquals("spotObjectGeneration", objectGenerationError.field());
        var authorityGenerationError = ServiceWireValidator.validate(fence.toBuilder()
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
                reply);
    }
}
