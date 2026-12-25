package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ActorRef;

import java.util.Arrays;
import java.util.List;

final class ZLinkServiceM6BActorCreateWireCodecTest {
    private final ZLinkServiceM6BWireCodec codec = new ZLinkServiceM6BWireCodec();

    @Test
    void command49RoundTripsSourceOperationDeadlineTargetAndPayload() {
        var payload =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "ZLinkFrameworkCreationRequest", "application/json", new byte[] {'{', '}'});
        var command =
                new ZLinkServiceM6BWireCodec.ActorCreate(
                        71,
                        11,
                        12,
                        RoutingId.from("source"),
                        4,
                        "actor-1",
                        "player",
                        RoutingId.from("target"),
                        5,
                        payload,
                        1_900_000_000_000L);

        var decoded =
                ZLinkControlWireTestDecoder.decodeActorCreateHeader(
                        codec, codec.encodeActorCreateHeader(command));

        assertEquals(command.correlation(), decoded.correlation());
        assertEquals(command.operationHigh(), decoded.operationHigh());
        assertEquals(command.operationLow(), decoded.operationLow());
        assertEquals(command.sourceNodeRid(), decoded.sourceNodeRid());
        assertEquals(command.sourceNodeGeneration(), decoded.sourceNodeGeneration());
        assertEquals(command.actorId(), decoded.actorId());
        assertEquals(command.stableType(), decoded.stableType());
        assertEquals(command.targetNodeRid(), decoded.targetNodeRid());
        assertEquals(command.targetNodeGeneration(), decoded.targetNodeGeneration());
        assertEquals(command.payload().descriptor(), decoded.payload().descriptor());
        assertArrayEquals(command.payload().payload(), decoded.payload().payload());
        assertEquals(command.deadlineUnixMs(), decoded.deadlineUnixMs());
    }

    @Test
    void highBitOpaqueTokensRoundTripAcrossActorCreate() {
        long highBit = Long.MIN_VALUE;
        var payload =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "ZLinkFrameworkCreationRequest", "application/json", new byte[0]);
        var command =
                new ZLinkServiceM6BWireCodec.ActorCreate(
                        Long.MAX_VALUE,
                        highBit,
                        12,
                        RoutingId.from("source"),
                        highBit,
                        "actor-1",
                        "player",
                        RoutingId.from("target"),
                        highBit,
                        payload,
                        1_900_000_000_000L);
        var decoded =
                ZLinkControlWireTestDecoder.decodeActorCreateHeader(
                        codec, codec.encodeActorCreateHeader(command));
        assertEquals(command.targetNodeGeneration(), decoded.targetNodeGeneration());
        assertEquals(command.sourceNodeGeneration(), decoded.sourceNodeGeneration());
        assertEquals(command.operationHigh(), decoded.operationHigh());
        assertEquals(command.payload().descriptor(), decoded.payload().descriptor());
        assertArrayEquals(command.payload().payload(), decoded.payload().payload());
        var overbound =
                new ZLinkServiceM6BWireCodec.ActorCreate(
                        highBit,
                        highBit,
                        12,
                        RoutingId.from("source"),
                        highBit,
                        "actor-1",
                        "player",
                        RoutingId.from("target"),
                        highBit,
                        payload,
                        1_900_000_000_000L);
        assertThrows(
                ZLinkServiceWireException.class, () -> codec.encodeActorCreateHeader(overbound));
    }

    @Test
    void durableTerminalIsCorrelationFreeAndReplyUsesCurrentCorrelation() {
        var application =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "created", "application/json", new byte[] {1, 2, 3});
        var terminal =
                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                        0,
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                        new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED,
                                new ActorRef("actor-1", 9, "game", RoutingId.from("target"))),
                        application);
        byte[] durable = codec.encodeCreationOperationTerminal(terminal);

        var restored =
                codec.decodeCreationOperationTerminal(durable, "game", RoutingId.from("target"));
        var first = codec.encodeActorCreateReply(101, restored);
        var retry = codec.encodeActorCreateReply(202, restored);

        assertNotEquals(
                codec.decodeActorCreateReply(first, "game", RoutingId.from("target")).correlation(),
                codec.decodeActorCreateReply(retry, "game", RoutingId.from("target"))
                        .correlation());
        assertEquals(
                terminal.creation(),
                codec.decodeActorCreateReply(first, "game", RoutingId.from("target"))
                        .terminal()
                        .creation());
        assertEquals(application.descriptor(), restored.applicationPayload().descriptor());
        assertArrayEquals(application.payload(), restored.applicationPayload().payload());
        var remote =
                codec.decodeActorCreateReply(first, "game", RoutingId.from("target"))
                        .terminal()
                        .applicationPayload();
        assertEquals(application.descriptor(), remote.descriptor());
        assertArrayEquals(application.payload(), remote.payload());
        assertArrayEquals(durable, codec.encodeCreationOperationTerminal(restored));
    }

    @Test
    void malformedActorCreateReplyThrowsIllegalArgumentForProtocolError() {
        //  completeActorCreate converts any IllegalArgumentException (which
        //  every codec malformed-wire ZLinkServiceWireException derives from)
        //  into ZLinkFrameworkException(PROTOCOL_ERROR): a reply that can't be
        //  processed is a ProtocolError (spec 32-framework-error-model:91-92).
        //  This pins the inheritance that conversion relies on.
        assertTrue(
                IllegalArgumentException.class.isAssignableFrom(ZLinkServiceWireException.class));
        var terminal =
                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                        0,
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                        new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED,
                                new ActorRef("actor-1", 9, "game", RoutingId.from("target"))),
                        null);
        byte[] reply = codec.encodeActorCreateReply(101, terminal).getFirst();
        ZLinkServiceWireException failure =
                assertThrows(
                        ZLinkServiceWireException.class,
                        () ->
                                codec.decodeActorCreateReply(
                                        List.of(Arrays.copyOf(reply, reply.length - 1)),
                                        "game",
                                        RoutingId.from("target")));
        assertTrue(failure instanceof IllegalArgumentException);
    }

    @Test
    void actorCreateReplyRejectsSchemaMismatchedTerminalFailurePairs() {
        //  Schema terminal-failure-integrity (spec 51:43-47): the Actor create
        //  reply shares the generated pairing predicate, so a mismatched pair
        //  (104+3: actorAlreadyExists pairs only with conflict) and an unknown
        //  code (outside the enum) are protocol errors before dispatch.
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.encodeActorCreateReply(
                                101,
                                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                        104,
                                        FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE,
                                        null,
                                        null)));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.encodeActorCreateReply(
                                102,
                                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                        105, Integer.MAX_VALUE, null, null)));
        //  The exact schema pair still encodes, and a failed reply carries no
        //  creation tail (the failure producers pass creation == null; the
        //  encoder formerly wrote the tail unconditionally and NPEd).
        var failed =
                codec.decodeActorCreateReply(
                        codec.encodeActorCreateReply(
                                103,
                                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                        107,
                                        FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE,
                                        null,
                                        null)),
                        "game",
                        RoutingId.from("target"));
        assertEquals(103, failed.correlation());
        assertEquals(107, failed.terminal().terminalResult());
        assertEquals(
                FRAMEWORK_ERROR_CODE_ACTOR_ALREADY_EXISTS_VALUE, failed.terminal().failureCode());
        assertEquals(null, failed.terminal().creation());
    }

    @Test
    void rejectedCreationTerminalRequiresAndRoundTripsObjectIdentity() {
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED, null));
        var target = RoutingId.from("target");
        var application =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "rejected", "application/json", new byte[] {'{', '}'});
        var rejected =
                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                        0,
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                        new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED,
                                new ActorRef("actor-1", 17L, "game", target)),
                        application);
        byte[] durable = codec.encodeCreationOperationTerminal(rejected);
        var restored = codec.decodeCreationOperationTerminal(durable, "game", target);
        assertEquals(rejected.creation(), restored.creation());
        var replayed =
                codec.decodeActorCreateReply(
                        codec.encodeActorCreateReply(303, restored), "game", target);
        assertEquals(rejected.creation(), replayed.terminal().creation());
        assertThrows(
                ZLinkServiceWireException.class,
                () -> codec.decodeCreationOperationTerminal(durable, null, target));
        assertThrows(
                ZLinkServiceWireException.class,
                () -> codec.decodeCreationOperationTerminal(durable, "game", null));
        assertArrayEquals(durable, codec.encodeCreationOperationTerminal(restored));
    }
}
