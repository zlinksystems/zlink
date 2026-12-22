package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.time.Instant;
import java.util.HexFormat;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.stream.StreamSupport;

final class ZLinkCanonicalRelocationTransitionOwnerTest {
    @Test
    void validatedCommandWithoutSemanticOwnerFailsClosed() throws Exception {
        var fixture =
                new ObjectMapper()
                        .readTree(
                                Files.readString(
                                        ZLinkWireFiles.golden("relocation-control-v2.json")));
        var prepareFixture =
                StreamSupport.stream(fixture.path("canonical").spliterator(), false)
                        .filter(
                                entry ->
                                        "relocationPrepareRestore"
                                                .equals(entry.path("name").asText()))
                        .findFirst()
                        .orElseThrow();
        byte[] prepareBytes =
                HexFormat.of().parseHex(prepareFixture.path("framesHex").get(0).asText());
        var record =
                ZLinkServiceM6AWireCodec.decodeRecord(
                        ByteBuffer.wrap(ZLinkWireFiles.serviceRecord(prepareBytes)));
        var prepare = record.getRelocationPrepare();
        var source = RoutingId.from("node-a");
        var arrival = Instant.now();
        var rejected = new IllegalStateException("relocation prepare has no state owner");
        var owner =
                new ZLinkCanonicalRelocationTransitionOwner(
                        new ZLinkCanonicalRelocationTransitionOwner.StateMachine() {
                            @Override
                            public CompletionStage<Void> applyRecord(
                                    RoutingId transportSource,
                                    ServiceWireV1.ServiceRecord incoming,
                                    byte[] payload,
                                    ByteString frozenFieldBytes) {
                                throw new AssertionError("prepare entered the one-way transition");
                            }

                            @Override
                            public CompletionStage<ServiceWireV1.ServiceRecord> claimPrepare(
                                    RoutingId transportSource,
                                    Long sequence,
                                    ServiceWireV1.RelocationPrepare incoming,
                                    Instant arrivedAt) {
                                assertEquals(source, transportSource);
                                assertEquals(1L, sequence);
                                assertSame(prepare, incoming);
                                assertSame(arrival, arrivedAt);
                                return CompletableFuture.failedFuture(rejected);
                            }
                        });

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                owner.claimPrepare(source, 1L, prepare, arrival)
                                        .toCompletableFuture()
                                        .join());
        assertSame(rejected, failure.getCause());
    }
}
