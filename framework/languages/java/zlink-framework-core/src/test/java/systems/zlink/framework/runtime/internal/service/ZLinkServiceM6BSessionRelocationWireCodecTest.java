package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.ActorIdentity;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.ActorRouteFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.RelocationCoordinatorFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.RelocationIdentity;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.RelocationRole;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SessionOwnerFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SessionRelocationRoute;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SessionRelocationRouteAction;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SessionRelocationSeal;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SessionRelocationSealed;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

final class ZLinkServiceM6BSessionRelocationWireCodecTest {
    private static final RoutingId SOURCE = RoutingId.from("source");
    private static final RoutingId TARGET = RoutingId.from("target");
    private static final RoutingId SESSION = RoutingId.from("session");

    private final ZLinkServiceM6BWireCodec codec = new ZLinkServiceM6BWireCodec();

    @Test
    void bindingAbsentIsAValidWireAndRuntimeResult() throws Exception {
        for (String name : List.of("sessionRelocationSealed", "sessionRelocationBindingAbsent")) {
            byte[] input = golden(name);
            var decoded = ZLinkControlWireTestDecoder.decodeSessionRelocationSealed(codec, input);
            assertEquals(
                    name.equals("sessionRelocationSealed")
                            ? ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED
                            : ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                    decoded.result());
            assertArrayEquals(input, codec.encodeSessionRelocationSealed(decoded));
        }
        JsonNode fixture = new ObjectMapper().readTree(Files.readString(sharedFixture()));
        for (JsonNode entry : fixture.path("reject")) {
            byte[] input =
                    ZLinkWireFiles.serviceRecord(
                            HexFormat.of().parseHex(entry.path("framesHex").get(0).asText()));
            assertThrows(
                    ZLinkServiceWireException.class,
                    () -> ZLinkControlWireTestDecoder.decodeSessionRelocationSealed(codec, input));
        }
        var sealed =
                ZLinkServiceM6AWireCodec.parseRecord(
                        java.nio.ByteBuffer.wrap(golden("sessionRelocationSealed")))
                        .toBuilder();
        sealed.getSessionRelocationSealedBuilder().setSealResultValue(0);
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeSessionRelocationSealed(
                                codec, ZLinkWireFiles.serviceRecord(sealed.build().toByteArray())));
        byte[] bytes = golden("sessionRelocationBindingAbsent");
        var absent = ZLinkControlWireTestDecoder.decodeSessionRelocationSealed(codec, bytes);
        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                absent.result());
        assertFalse(absent.sealed());
        assertArrayEquals(bytes, codec.encodeSessionRelocationSealed(absent));
    }

    @Test
    void commands42And43MatchTheExactSharedShape() throws Exception {
        SessionRelocationSeal seal = seal();
        assertEquals(
                seal,
                ZLinkControlWireTestDecoder.decodeSessionRelocationSeal(
                        codec, codec.encodeSessionRelocationSeal(seal)));
        assertArrayEquals(golden("sessionRelocationSeal"), codec.encodeSessionRelocationSeal(seal));

        SessionRelocationSealed sealed =
                new SessionRelocationSealed(
                        seal.relocation(),
                        seal.coordinator(),
                        seal.actor(),
                        seal.session(),
                        ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED);
        assertEquals(
                sealed,
                ZLinkControlWireTestDecoder.decodeSessionRelocationSealed(
                        codec, codec.encodeSessionRelocationSealed(sealed)));
        assertArrayEquals(
                golden("sessionRelocationSealed"), codec.encodeSessionRelocationSealed(sealed));
        assertTrue(sealed.echoes(seal));
        assertFalse(
                new SessionRelocationSealed(
                                seal.relocation(),
                                seal.coordinator(),
                                seal.actor(),
                                new SessionOwnerFence(SOURCE, 2, "session-owner", 8, SESSION, 7),
                                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED)
                        .echoes(seal));
    }

    @Test
    void command44CommitAndAbortMatchTheExactSharedShape() throws Exception {
        SessionRelocationRoute commit = commit();
        assertEquals(
                commit,
                ZLinkControlWireTestDecoder.decodeSessionRelocationRoute(
                        codec, codec.encodeSessionRelocationRoute(commit)));
        assertArrayEquals(
                golden("sessionRelocationRouteCommit"), codec.encodeSessionRelocationRoute(commit));

        SessionRelocationRoute abort = abort();
        assertEquals(
                abort,
                ZLinkControlWireTestDecoder.decodeSessionRelocationRoute(
                        codec, codec.encodeSessionRelocationRoute(abort)));
        assertArrayEquals(
                golden("sessionRelocationRouteAbort"), codec.encodeSessionRelocationRoute(abort));
    }

    @Test
    void removedSequenceAndCommand45ShapesAreRejected() {
        byte[] sealed =
                codec.encodeSessionRelocationSealed(
                        new SessionRelocationSealed(
                                relocation(),
                                coordinator(),
                                actorRoute(),
                                session(),
                                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeSessionRelocationSealed(
                                codec, Arrays.copyOf(sealed, sealed.length + Long.BYTES)));

        byte[] retiredCommand45 = {(byte) 0xea, 0x02, 0x00};
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeSessionRelocationRoute(
                                codec, ZLinkWireFiles.serviceRecord(retiredCommand45)));
    }

    @Test
    void exactRolesAndMonotonicCommitFenceAreRequired() {
        SessionRelocationRoute abort = abort();
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        new SessionRelocationRoute(
                                abort.relocation(),
                                abort.coordinator(),
                                RelocationRole.TARGET,
                                abort.actor(),
                                abort.session(),
                                abort.action(),
                                0,
                                11,
                                null,
                                0,
                                0));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        new SessionRelocationRoute(
                                relocation(),
                                coordinator(),
                                RelocationRole.TARGET,
                                actor(),
                                session(),
                                SessionRelocationRouteAction.COMMIT,
                                11,
                                11,
                                TARGET,
                                4,
                                5));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        new SessionRelocationSeal(
                                relocation(),
                                coordinator(),
                                RelocationRole.TARGET,
                                actorRoute(),
                                session(),
                                TARGET,
                                4));
    }

    private static SessionRelocationSeal seal() {
        return new SessionRelocationSeal(
                relocation(),
                coordinator(),
                RelocationRole.SOURCE,
                actorRoute(),
                session(),
                TARGET,
                4);
    }

    private static ActorRouteFence actorRoute() {
        return new ActorRouteFence(new ZLinkBackendActorRef(SOURCE, "actor-1", 5), 2, 11, 13);
    }

    private static SessionRelocationRoute commit() {
        return new SessionRelocationRoute(
                relocation(),
                coordinator(),
                RelocationRole.TARGET,
                actor(),
                session(),
                SessionRelocationRouteAction.COMMIT,
                11,
                12,
                TARGET,
                4,
                5);
    }

    private static SessionRelocationRoute abort() {
        return new SessionRelocationRoute(
                relocation(),
                coordinator(),
                RelocationRole.SOURCE,
                actor(),
                session(),
                SessionRelocationRouteAction.ABORT,
                0,
                11,
                null,
                0,
                0);
    }

    private static RelocationIdentity relocation() {
        return new RelocationIdentity(7, 9);
    }

    private static RelocationCoordinatorFence coordinator() {
        return new RelocationCoordinatorFence("coordinator", 3, SOURCE, 2, "store-v17");
    }

    private static ActorIdentity actor() {
        return new ActorIdentity("actor-1", 5);
    }

    private static SessionOwnerFence session() {
        return new SessionOwnerFence(SOURCE, 2, "session-owner", 8, SESSION, 6);
    }

    private static byte[] golden(String name) throws Exception {
        JsonNode fixture = new ObjectMapper().readTree(Files.readString(sharedFixture()));
        for (JsonNode canonical : fixture.path("canonical")) {
            if (name.equals(canonical.path("name").asText())) {
                return ZLinkWireFiles.serviceRecord(
                        HexFormat.of().parseHex(canonical.path("framesHex").get(0).asText()));
            }
        }
        throw new AssertionError("missing shared canonical frame: " + name);
    }

    private static Path sharedFixture() {
        return ZLinkWireFiles.golden("session-relocation-barrier-v2.json");
    }
}
