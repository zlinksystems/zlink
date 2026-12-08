package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

final class ZLinkAggregateOwnerLocationGoldenTest {
    @Test
    void exportAggregateOwnerLocationGolden() throws Exception {
        var golden = ZLinkLocationGolden.readAggregateStorage().get("aggregateOwnerLocationCommit");
        var input = golden.get("input");
        var fence =
                ZLinkAggregateFence.markerlessRelocation(
                        UUID.fromString(input.get("relocationId").asText()));
        assertEquals(input.get("relocationId").asText(), fence.aggregateId().toString());
        var source = input.get("source");
        var target = input.get("target");
        var actorInput = input.get("participants").get(0);
        var spotInput = input.get("participants").get(1);
        var currentSpot = actorInput.get("currentSpot");
        var spotKind =
                ZLinkSpotKind.valueOf(currentSpot.get("kind").asText().toUpperCase(Locale.ROOT));
        var spotCodec = new ZLinkServiceAuthorityPayloadCodec();
        var actorCodec = new ZLinkActorAuthorityPayloadCodec();
        var sourceRid = RoutingId.fromHex(source.get("routingIdHex").asText());
        var targetRid = RoutingId.fromHex(target.get("routingIdHex").asText());
        byte[] spotSeal =
                spotCodec.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        spotInput.get("stableType").asText(),
                        id(spotInput),
                        source.get("ownerId").asText(),
                        number(source, "ownerLeaseGeneration"),
                        source.get("meshName").asText(),
                        sourceRid,
                        number(source, "nodeGeneration"));
        var spot = spotCodec.decode(spotSeal).orElseThrow().user().orElseThrow();
        byte[] spotCommit =
                spotCodec.encodeUser(
                        spot.state(),
                        spot.stableType(),
                        spot.spotId(),
                        target.get("ownerId").asText(),
                        number(target, "ownerLeaseGeneration"),
                        target.get("meshName").asText(),
                        targetRid,
                        number(target, "nodeGeneration"));
        byte[] actorSeal =
                actorCodec.encode(
                        ZLinkActorAuthorityPayloadCodec.State.READY,
                        actorInput.get("stableType").asText(),
                        id(actorInput),
                        currentSpot.get("id").asText(),
                        number(currentSpot, "generation"),
                        spotKind.value(),
                        source.get("ownerId").asText(),
                        number(source, "ownerLeaseGeneration"),
                        source.get("meshName").asText(),
                        sourceRid,
                        number(source, "nodeGeneration"));
        var actor = actorCodec.decode(actorSeal).orElseThrow();
        byte[] actorCommit =
                actorCodec.encode(
                        actor.state(),
                        actor.stableType(),
                        actor.actorId(),
                        actor.currentSpotId(),
                        actor.currentSpotGeneration(),
                        actor.currentSpotKind(),
                        target.get("ownerId").asText(),
                        number(target, "ownerLeaseGeneration"),
                        target.get("meshName").asText(),
                        targetRid,
                        number(target, "nodeGeneration"));
        assertEquals(
                new ZLinkServiceAuthorityPayloadCodec.UserSpotAuthority(
                        spot.state(),
                        spot.stableType(),
                        spot.spotId(),
                        target.get("ownerId").asText(),
                        number(target, "ownerLeaseGeneration"),
                        target.get("meshName").asText(),
                        targetRid,
                        number(target, "nodeGeneration")),
                spotCodec.decode(spotCommit).orElseThrow().user().orElseThrow());
        assertEquals(
                new ZLinkActorAuthorityPayloadCodec.ActorAuthority(
                        actor.state(),
                        actor.stableType(),
                        actor.actorId(),
                        actor.currentSpotId(),
                        actor.currentSpotGeneration(),
                        actor.currentSpotKind(),
                        target.get("ownerId").asText(),
                        number(target, "ownerLeaseGeneration"),
                        target.get("meshName").asText(),
                        targetRid,
                        number(target, "nodeGeneration")),
                actorCodec.decode(actorCommit).orElseThrow());
        byte[] membership = "[]".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        var participants =
                List.of(
                        participant(actorInput, actorSeal, membership),
                        participant(spotInput, spotSeal, membership));
        var hex = HexFormat.of();
        var sha = MessageDigest.getInstance("SHA-256");
        Map<String, Object> result = new LinkedHashMap<>();
        result.put(
                "participants",
                List.of(
                        exported(actorSeal, actorCommit, membership, hex, sha),
                        exported(spotSeal, spotCommit, membership, hex, sha)));
        result.put(
                "digestSha256", hex.formatHex(ZLinkAggregateInventoryStore.digest(participants)));
        var mapper = new ObjectMapper();
        String output = System.getenv("ZLINK_AGGREGATE_OWNER_LOCATION_GOLDEN_OUTPUT");
        if (output != null)
            Files.writeString(
                    Path.of(output),
                    mapper.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        assertEquals(mapper.valueToTree(result), golden.get("expected"));
    }

    private static String id(JsonNode participant) {
        String key = participant.get("authorityKey").asText();
        return key.substring(key.lastIndexOf(':') + 1);
    }

    private static long number(JsonNode node, String field) {
        return Long.parseLong(node.get(field).asText());
    }

    private static ZLinkAggregateParticipant participant(
            JsonNode input, byte[] seal, byte[] membership) {
        var transition =
                switch (input.get("ownerTransition").asText()) {
                    case "newOwner" -> ZLinkAuthorityGenerationTransition.NEW_OWNER;
                    case "preserve" -> ZLinkAuthorityGenerationTransition.PRESERVE;
                    default -> throw new IllegalArgumentException("unknown owner transition");
                };
        return new ZLinkAggregateParticipant(
                input.get("authorityKey").asText(),
                number(input, "objectGeneration"),
                1,
                input.get("expectedStoreVersion").asText(),
                transition,
                seal,
                membership);
    }

    private static Map<String, String> exported(
            byte[] seal, byte[] commit, byte[] membership, HexFormat hex, MessageDigest sha) {
        Map<String, String> result = new LinkedHashMap<>();
        result.put("sealAuthorityPayloadHex", hex.formatHex(seal));
        result.put("authorityPayloadSha256", hex.formatHex(sha.digest(seal)));
        result.put("membershipMutationHex", hex.formatHex(membership));
        result.put("commitAuthorityPayloadHex", hex.formatHex(commit));
        return result;
    }
}
