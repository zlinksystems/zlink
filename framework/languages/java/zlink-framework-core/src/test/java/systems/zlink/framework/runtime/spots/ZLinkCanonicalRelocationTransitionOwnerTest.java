package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.stream.StreamSupport;

final class ZLinkCanonicalRelocationTransitionOwnerTest {
    @Test
    void validatedCommandWithoutSemanticOwnerFailsClosed() throws Exception {
        var fixture = new ObjectMapper().readTree(Files.readString(fixture()));
        var prepareFixture =
                StreamSupport.stream(fixture.path("canonical").spliterator(), false)
                        .filter(
                                entry ->
                                        "relocationPrepareRestore"
                                                .equals(entry.path("name").asText()))
                        .findFirst()
                        .orElseThrow();
        byte[] prepare = HexFormat.of().parseHex(prepareFixture.path("hex").asText());
        var owner =
                new ZLinkCanonicalRelocationTransitionOwner(
                        ZLinkCanonicalRelocationTransitionOwner.unavailable());

        CompletionException failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                owner.handle(RoutingId.from("node-a"), prepare)
                                        .toCompletableFuture()
                                        .join());

        IllegalStateException rejected =
                assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertEquals(
                "canonical relocation command 40 has no production state owner",
                rejected.getMessage());
    }

    @Test
    void malformedCommandNeverReachesSemanticOwner() {
        int[] calls = {0};
        var owner =
                new ZLinkCanonicalRelocationTransitionOwner(
                        (source, requestSequence, command, encoded) -> {
                            calls[0]++;
                            return CompletableFuture.completedFuture(null);
                        });

        assertThrows(
                IllegalArgumentException.class,
                () -> owner.handle(RoutingId.from("node-a"), new byte[] {0x5a, 0x4d, 1, 39, 0}));
        assertEquals(0, calls[0]);
    }

    private static Path fixture() {
        return ZLinkWireFiles.golden("relocation-control-v1.json");
    }
}
