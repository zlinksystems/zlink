package systems.zlink.framework.runtime.internal.locations;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

final class ZLinkLocationGolden {
    private static final HexFormat HEX = HexFormat.of();

    private ZLinkLocationGolden() {}

    static JsonNode readAggregateStorage() {
        Path path = ZLinkWireFiles.golden("aggregate-storage-v1.json");
        try {
            return new ObjectMapper().readTree(path.toFile());
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("cannot read aggregate storage golden", failure);
        }
    }

    static List<ZLinkAggregateParticipant> participants(JsonNode vector) {
        var inputs = vector.get("participantHashInputs");
        var payload = HEX.parseHex(inputs.get("authorityPayloadHex").asText());
        var mutation = HEX.parseHex(inputs.get("membershipMutationHex").asText());
        var participants = new ArrayList<ZLinkAggregateParticipant>();
        for (var page : vector.get("pages")) {
            for (var entry : page.get("decoded").get("entries")) {
                participants.add(
                        new ZLinkAggregateParticipant(
                                entry.get("authorityKey").asText(),
                                1,
                                1,
                                entry.get("expectedStoreVersion").asText(),
                                entry.get("ownerTransition").asText().equals("preserve")
                                        ? ZLinkAuthorityGenerationTransition.PRESERVE
                                        : ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                payload,
                                mutation));
            }
        }
        return participants;
    }

    static ZLinkStoreKey providerKey(String goldenKey) {
        return new ZLinkStoreKey(goldenKey.replaceFirst("^golden:", "zlink:v11:"));
    }
}
