package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.util.HexFormat;
import java.util.List;

/**
 * Session-Actor binding §4: every runtime encodes the stored Session owner identity unchanged in
 * commands 51 and 54, and the receiving Session owner accepts only an exact match with its current
 * values. The same bytes are checked by the .NET, Node.js and C++ suites.
 */
class ZLinkSessionOwnerIdentityContractTest {
    private static final HexFormat HEX = HexFormat.of();

    // Protoc emits these bytes from the identities in the shared fixture.
    private static final List<String> ACCEPTED =
            List.of(
                    "9a03610a240a076163746f722d6110011a0a6163746f722d6e6f64652102000000000000002803300412390a0c73657373696f6e2d6e6f64651105000000000000001a1173657373696f6e2d686f73742d3766336120062a0973657373696f6e2d613007",
                    "b20348080912076163746f722d61180122390a0c73657373696f6e2d6e6f64651105000000000000001a1173657373696f6e2d686f73742d3766336120062a0973657373696f6e2d613007");
    private static final List<String> OWNER_ID_DIFFERS =
            List.of(
                    "9a03620a240a076163746f722d6110011a0a6163746f722d6e6f646521020000000000000028033004123a0a0c73657373696f6e2d6e6f64651105000000000000001a1273657373696f6e2d686f73742d6f7468657220062a0973657373696f6e2d613007",
                    "b20349080912076163746f722d611801223a0a0c73657373696f6e2d6e6f64651105000000000000001a1273657373696f6e2d686f73742d6f7468657220062a0973657373696f6e2d613007");
    private static final List<String> LEASE_DIFFERS =
            List.of(
                    "9a03610a240a076163746f722d6110011a0a6163746f722d6e6f64652102000000000000002803300412390a0c73657373696f6e2d6e6f64651105000000000000001a1173657373696f6e2d686f73742d3766336120052a0973657373696f6e2d613007",
                    "b20348080912076163746f722d61180122390a0c73657373696f6e2d6e6f64651105000000000000001a1173657373696f6e2d686f73742d3766336120052a0973657373696f6e2d613007");

    @Test
    void commandsCarryTheDescriptorIdentityAndTheSessionOwnerComparesItExactly() throws Exception {
        JsonNode fixture = fixture();
        JsonNode owner = fixture.get("sessionOwner");
        JsonNode session = fixture.get("session");
        JsonNode actor = fixture.get("actor");
        var local =
                new ZLinkInternalMeshNode.PeerAuthorityFence(
                        RoutingId.from(HEX.parseHex(owner.get("nodeRidHex").asText())),
                        owner.get("nodeGeneration").asLong(),
                        owner.get("ownerId").asText(),
                        owner.get("leaseGeneration").asLong());
        var retired =
                new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                        local.sourceNodeRid(),
                        local.sourceNodeGeneration(),
                        local.ownerId(),
                        local.ownerLeaseGeneration(),
                        RoutingId.from(HEX.parseHex(session.get("sessionRidHex").asText())),
                        session.get("bindingGeneration").asLong());
        var actorRef =
                new ZLinkBackendActorRef(
                        RoutingId.from(HEX.parseHex(actor.get("ownerNodeRidHex").asText())),
                        actor.get("actorId").asText(),
                        actor.get("objectGeneration").asLong());
        var codec = new ZLinkServiceM6BWireCodec();

        // The Actor owner encodes the stored identity unchanged.
        assertArrayEquals(
                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                        HEX.parseHex(ACCEPTED.get(0))),
                codec.encodeBoundSessionReplaced(
                        new ZLinkServiceM6BWireCodec.BoundSessionReplaced(
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        actorRef,
                                        actor.get("ownerNodeGeneration").asLong(),
                                        actor.get("authorityOwnerGeneration").asLong(),
                                        actor.get("ownerLeaseGeneration").asLong()),
                                retired)));
        assertArrayEquals(
                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                        HEX.parseHex(ACCEPTED.get(1))),
                codec.encodeBoundSessionClose(
                        new ZLinkServiceM6BWireCodec.BoundSessionClose(
                                fixture.get("correlation").asLong(),
                                actorRef.actorId(),
                                actorRef.generation(),
                                retired)));

        // The Session owner accepts only an exact match with its current values.
        assertTrue(identifies(local, codec, ACCEPTED.get(0), true));
        assertTrue(identifies(local, codec, ACCEPTED.get(1), false));
        assertFalse(identifies(local, codec, OWNER_ID_DIFFERS.get(0), true), "owner ID");
        assertFalse(identifies(local, codec, OWNER_ID_DIFFERS.get(1), false), "owner ID");
        assertFalse(identifies(local, codec, LEASE_DIFFERS.get(0), true), "lease generation");
        assertFalse(identifies(local, codec, LEASE_DIFFERS.get(1), false), "lease generation");
    }

    @Test
    void aMissingSessionOwnerDescriptorTravelsAsUnavailable() throws Exception {
        JsonNode unavailable = fixture().get("descriptorUnavailable");
        int terminal = Integer.parseInt(unavailable.get("terminalResult").asText());
        int code = FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
        assertEquals("Unavailable", unavailable.get("errorKind").asText());
        assertArrayEquals(
                new int[] {terminal, code},
                ZLinkRequestFailureMapping.outgoing(ZLinkFrameworkErrorKind.UNAVAILABLE));
        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkBackendRequestResult.fromWireTerminal(terminal).toFrameworkErrorKind(code));
    }

    private static JsonNode fixture() throws Exception {
        return new ObjectMapper()
                .readTree(
                        ZLinkWireFiles.protocolFixture("session-owner-identity-v1.json").toFile());
    }

    private static boolean identifies(
            ZLinkInternalMeshNode.PeerAuthorityFence local,
            ZLinkServiceM6BWireCodec codec,
            String hex,
            boolean replaced) {
        byte[] frame = ZLinkWireFiles.serviceRecord(HEX.parseHex(hex));
        var fence =
                replaced
                        ? ZLinkControlWireTestDecoder.decodeBoundSessionReplaced(codec, frame)
                                .retiredSession()
                        : ZLinkControlWireTestDecoder.decodeBoundSessionClose(codec, frame)
                                .session();
        return local.identifies(
                fence.sessionOwnerNodeRid(),
                fence.sessionOwnerNodeGeneration(),
                fence.sessionOwnerId(),
                fence.sessionOwnerLeaseGeneration());
    }
}
