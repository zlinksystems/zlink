package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

final class ZLinkServiceM6BUserSpotWireCodecTest {
    private final ZLinkServiceM6BWireCodec codec = new ZLinkServiceM6BWireCodec();

    @Test
    void command47RoundTripsTargetPayloadAndLifecycleFence() {
        var command =
                new ZLinkServiceM6BWireCodec.UserSpotCreate(
                        11,
                        12,
                        13,
                        RoutingId.from("source"),
                        14,
                        "room",
                        "room-v1",
                        RoutingId.from("target"),
                        17,
                        payload(),
                        1_900_000_000_000L);

        byte[] encoded = codec.encodeUserSpotCreateHeader(command);
        var decoded = ZLinkControlWireTestDecoder.decodeUserSpotCreateHeader(codec, encoded);

        assertEquals(command.targetNodeRid(), decoded.targetNodeRid());
        assertEquals(command.targetNodeGeneration(), decoded.targetNodeGeneration());
        assertEquals(command.payload().descriptor(), decoded.payload().descriptor());
        assertArrayEquals(command.payload().payload(), decoded.payload().payload());
        assertArrayEquals(encoded, codec.encodeUserSpotCreateHeader(decoded));
    }

    @Test
    void command48RoundTripsExactSpotAndStoreFence() {
        var command =
                new ZLinkServiceM6BWireCodec.UserSpotClose(
                        21,
                        22,
                        23,
                        RoutingId.from("source"),
                        24,
                        new ZLinkServiceM6BWireCodec.UserSpotCloseFence(
                                "room", 25, RoutingId.from("target"), 26, 27, "store-28"),
                        1_900_000_000_100L);

        byte[] encoded = codec.encodeUserSpotCloseHeader(command);

        assertEquals(
                command, ZLinkControlWireTestDecoder.decodeUserSpotCloseHeader(codec, encoded));
        assertArrayEquals(
                encoded,
                codec.encodeUserSpotCloseHeader(
                        ZLinkControlWireTestDecoder.decodeUserSpotCloseHeader(codec, encoded)));
    }

    @Test
    void highBitOpaqueTokensRoundTripAcrossUserSpotCommandsAndReplies() {
        long highBit = Long.MIN_VALUE;
        var create =
                new ZLinkServiceM6BWireCodec.UserSpotCreate(
                        Long.MAX_VALUE,
                        highBit,
                        13,
                        RoutingId.from("source"),
                        highBit,
                        "room",
                        "room-v1",
                        RoutingId.from("target"),
                        highBit,
                        payload(),
                        1_900_000_000_000L);
        var decodedCreate =
                ZLinkControlWireTestDecoder.decodeUserSpotCreateHeader(
                        codec, codec.encodeUserSpotCreateHeader(create));
        assertEquals(create.targetNodeGeneration(), decodedCreate.targetNodeGeneration());
        assertEquals(create.sourceNodeGeneration(), decodedCreate.sourceNodeGeneration());
        assertEquals(create.payload().descriptor(), decodedCreate.payload().descriptor());
        assertArrayEquals(create.payload().payload(), decodedCreate.payload().payload());
        var close =
                new ZLinkServiceM6BWireCodec.UserSpotClose(
                        Long.MAX_VALUE,
                        highBit,
                        23,
                        RoutingId.from("source"),
                        highBit,
                        new ZLinkServiceM6BWireCodec.UserSpotCloseFence(
                                "room", 25, RoutingId.from("target"), highBit, 27, "store-28"),
                        1_900_000_000_100L);
        assertEquals(
                close,
                ZLinkControlWireTestDecoder.decodeUserSpotCloseHeader(
                        codec, codec.encodeUserSpotCloseHeader(close)));
        assertEquals(
                Long.MAX_VALUE,
                codec.decodeUserSpotCreateReply(
                                List.of(
                                        codec.encodeUserSpotCreateReply(
                                                Long.MAX_VALUE,
                                                107,
                                                FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE,
                                                null)))
                        .correlation());
        var createWire =
                ZLinkServiceM6AWireCodec.parseRecord(
                        ByteBuffer.wrap(codec.encodeUserSpotCreateHeader(create)))
                        .toBuilder();
        createWire.getUserSpotCreateBuilder().setCorrelation(highBit);
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeUserSpotCreateHeader(
                                codec,
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                        createWire.build().toByteArray())));
        var closeWire =
                ZLinkServiceM6AWireCodec.parseRecord(
                        ByteBuffer.wrap(codec.encodeUserSpotCloseHeader(close)))
                        .toBuilder();
        closeWire.getUserSpotCloseBuilder().setCorrelation(highBit);
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeUserSpotCloseHeader(
                                codec,
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                        closeWire.build().toByteArray())));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.encodeUserSpotCreateReply(
                                highBit,
                                107,
                                FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE,
                                null));
    }

    @Test
    void userSpotReplyTailIsPresentOnlyForSuccessfulMatchingOperation() {
        var created =
                new ZLinkServiceM6BWireCodec.UserSpotCreateTerminal(
                        ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED, "room", 31);
        var createReply =
                codec.decodeUserSpotCreateReply(
                        List.of(
                                codec.encodeUserSpotCreateReply(
                                        30, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE, created)));
        var closeTrue =
                codec.decodeUserSpotCloseReply(
                        codec.encodeUserSpotCloseReply(
                                32, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE, true));
        var closeFalse =
                codec.decodeUserSpotCloseReply(
                        codec.encodeUserSpotCloseReply(
                                33, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE, false));
        var failed =
                codec.decodeUserSpotCreateReply(
                        List.of(
                                codec.encodeUserSpotCreateReply(
                                        34,
                                        107,
                                        FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE,
                                        null)));

        assertEquals(created, createReply.success());
        assertTrue(closeTrue.closed());
        assertFalse(closeFalse.closed());
        assertEquals(107, failed.terminalResult());
        assertEquals(FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE, failed.failureCode());
        assertEquals(null, failed.success());
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.encodeUserSpotCreateReply(
                                1, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE, null));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.encodeUserSpotCloseReply(
                                1, 107, FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE, true));
    }

    @Test
    void malformedUserSpotCommandsAreRejectedBeforeDispatch() {
        byte[] create =
                codec.encodeUserSpotCreateHeader(
                        new ZLinkServiceM6BWireCodec.UserSpotCreate(
                                1,
                                2,
                                3,
                                RoutingId.from("source"),
                                4,
                                "room",
                                "room-v1",
                                RoutingId.from("target"),
                                17,
                                payload(),
                                5));
        byte[] close =
                codec.encodeUserSpotCloseHeader(
                        new ZLinkServiceM6BWireCodec.UserSpotClose(
                                1,
                                2,
                                3,
                                RoutingId.from("source"),
                                4,
                                new ZLinkServiceM6BWireCodec.UserSpotCloseFence(
                                        "room", 5, RoutingId.from("target"), 6, 7, "store"),
                                8));

        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeUserSpotCreateHeader(
                                codec, Arrays.copyOf(create, 4)));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeUserSpotCloseHeader(
                                codec, Arrays.copyOf(close, close.length - 1)));

        var missingTarget =
                ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(close)).toBuilder();
        missingTarget.getUserSpotCloseBuilder().clearTarget();
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeUserSpotCloseHeader(
                                codec,
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                        missingTarget.build().toByteArray())));
    }

    @Test
    void malformedWireExceptionIsIllegalArgumentForProtocolErrorMapping() {
        //  completeUserSpotCreate/completeUserSpotClose convert any
        //  IllegalArgumentException (which every codec malformed-wire
        //  ZLinkServiceWireException derives from) into
        //  ZLinkFrameworkException(PROTOCOL_ERROR): a reply that can't be
        //  processed is a ProtocolError (spec 32-framework-error-model:91-92).
        //  This pins the inheritance that conversion relies on.
        assertTrue(
                IllegalArgumentException.class.isAssignableFrom(ZLinkServiceWireException.class));
        ZLinkServiceWireException failure =
                assertThrows(
                        ZLinkServiceWireException.class,
                        () -> codec.decodeUserSpotCreateReply(List.of(new byte[] {1})));
        assertTrue(failure instanceof IllegalArgumentException);
    }

    @Test
    void replyTerminalFailurePairsFollowTheSchemaIntegrityTable() {
        //  Schema terminal-failure-integrity (spec 51:43-47,
        //  service-wire-v1.schema.json): a typed failure code must match its
        //  exact schema terminal and unknown codes are rejected before
        //  dispatch. The former loose typed-vs-boundary grouping accepted
        //  mismatches like 102+18 and 104+3.
        codec.encodeUserSpotCreateReply(1, 106, FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE, null);
        codec.encodeUserSpotCreateReply(
                2, 107, FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE, null);
        codec.encodeUserSpotCreateReply(
                3, 104, FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE, null);
        codec.encodeUserSpotCreateReply(4, 108, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE, null);
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.encodeUserSpotCreateReply(
                                5, 102, FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE, null));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.encodeUserSpotCreateReply(
                                6, 104, FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE, null));
        assertThrows(
                ZLinkServiceWireException.class,
                () -> codec.encodeUserSpotCreateReply(7, 105, Integer.MAX_VALUE, null));
        assertThrows(
                ZLinkServiceWireException.class,
                () -> codec.encodeUserSpotCreateReply(8, 106, 99, null));

        byte[] legal =
                codec.encodeUserSpotCreateReply(
                        9, 107, FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE, null);
        var mismatched = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(legal)).toBuilder();
        mismatched
                .getReplyBuilder()
                .setFailureCodeValue(FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE);
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.decodeUserSpotCreateReply(
                                List.of(
                                        systems.zlink.framework.testfixtures.ZLinkWireFiles
                                                .serviceRecord(mismatched.build().toByteArray()))));
    }

    private static ZLinkServiceM6AWireCodec.ApplicationPayload payload() {
        return new ZLinkServiceM6AWireCodec.ApplicationPayload(
                "ZLinkFrameworkCreationRequest", "application/json", new byte[] {'{', '}'});
    }
}
