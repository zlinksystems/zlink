package systems.zlink.framework.runtime.binding;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.io.IOException;
import java.nio.file.Files;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.StreamSupport;

final class ZLinkBoundSessionPushGolden {
    private static final JsonNode GOLDEN = load();

    private ZLinkBoundSessionPushGolden() {}

    static byte[] canonical(String name) {
        return entries("canonical").stream()
                .filter(entry -> entry.name().equals(name))
                .findFirst()
                .orElseThrow()
                .bytes();
    }

    static List<Head> malformed() {
        return entries("reject");
    }

    private static List<Head> entries(String category) {
        return StreamSupport.stream(GOLDEN.required(category).spliterator(), false)
                .map(
                        entry ->
                                new Head(
                                        entry.required("name").asText(),
                                        HexFormat.of()
                                                .parseHex(
                                                        entry.required("framesHex")
                                                                .required(0)
                                                                .asText())))
                .toList();
    }

    private static JsonNode load() {
        try {
            return new ObjectMapper()
                    .readTree(
                            Files.readString(ZLinkWireFiles.golden("bound-session-send-v2.json")));
        } catch (IOException failure) {
            throw new AssertionError(failure);
        }
    }

    record Head(String name, byte[] bytes) {}
}
