package systems.zlink.framework.testsupport;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.io.IOException;

public final class ZLinkLocationContentionFixture {
    private ZLinkLocationContentionFixture() {}

    public static JsonNode scenario(String name) throws IOException {
        return new ObjectMapper()
                .readTree(ZLinkWireFiles.conformance("location-contention-v1.json").toFile())
                .required(name);
    }
}
