package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import com.google.protobuf.CodedOutputStream;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.zip.CRC32C;

final class ZLinkRelocationPayloadTransferTest {
    private static final byte[] STATE = {1, 2, 3, 4};

    @Test
    void manifestAndChunksPreserveTheExactPayloadCrc32c() throws IOException {
        byte[] payload = relocationStream();
        int chunkLimit = payload.length / 4 + 1;

        var manifest = ZLinkRelocationPayloadTransfer.manifest(payload, chunkLimit);
        assertEquals(payload.length, manifest.totalLength());
        assertEquals(4, manifest.chunkCount());
        var expectedChecksum = new CRC32C();
        expectedChecksum.update(payload);
        assertEquals(expectedChecksum.getValue(), manifest.checksumCrc32c());

        var chunks = ZLinkRelocationPayloadTransfer.chunks(payload, chunkLimit);
        assertEquals(
                List.of(chunkLimit, chunkLimit, chunkLimit, payload.length - 3 * chunkLimit),
                chunks.stream().map(chunk -> chunk.length).toList());
        var assembly = new ZLinkRelocationPayloadTransfer.Assembler(manifest);
        for (int index = 0; index < chunks.size(); index++) {
            assembly.accept(index, chunks.get(index));
        }
        var received = assembly.assembled().toCompletableFuture().join();
        assertArrayEquals(payload, received.bytes());
        assertArrayEquals(STATE, received.envelope().applicationStates().getFirst().payload());
    }

    @Test
    void assemblerRejectsManifestChecksumMismatchWithoutReturningPartialPayload()
            throws IOException {
        byte[] payload = relocationStream();
        var expectedChecksum = new CRC32C();
        expectedChecksum.update(payload);
        var manifest =
                new ZLinkCanonicalRelocationProtocol.Manifest(
                        payload.length, 1, expectedChecksum.getValue() ^ 1);
        var assembly = new ZLinkRelocationPayloadTransfer.Assembler(manifest);

        assembly.accept(0, payload);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> assembly.assembled().toCompletableFuture().join());
        assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertTrue(failure.getCause().getMessage().contains("relocation-stream-crc32c"));
    }

    @Test
    void assemblerRejectsAConflictingDuplicateButAcceptsAnIdenticalRetry() throws IOException {
        byte[] payload = relocationStream();
        int chunkLimit = payload.length - 2;
        var manifest = ZLinkRelocationPayloadTransfer.manifest(payload, chunkLimit);
        var assembly = new ZLinkRelocationPayloadTransfer.Assembler(manifest);
        var chunks = ZLinkRelocationPayloadTransfer.chunks(payload, chunkLimit);
        byte[] first = chunks.getFirst();
        byte[] conflicting = first.clone();
        conflicting[conflicting.length - 1] ^= 1;

        assembly.accept(0, first);
        assembly.accept(0, first);
        assertFalse(assembly.assembled().toCompletableFuture().isDone());
        assembly.accept(0, conflicting);

        assertThrows(
                CompletionException.class, () -> assembly.assembled().toCompletableFuture().join());
    }

    @Test
    void retransmissionReplacesThePartialAssemblyInOrdinalOrder() throws IOException {
        byte[] payload = relocationStream();
        int chunkLimit = payload.length - 2;
        var manifest = ZLinkRelocationPayloadTransfer.manifest(payload, chunkLimit);
        var assembly = new ZLinkRelocationPayloadTransfer.Assembler(manifest);
        var chunks = ZLinkRelocationPayloadTransfer.chunks(payload, chunkLimit);
        byte[] partial = chunks.getFirst().clone();
        partial[partial.length - 1] ^= 1;

        assembly.accept(0, partial);
        assertFalse(assembly.assembled().toCompletableFuture().isDone());
        assembly.discardPartial();
        assembly.accept(0, chunks.getFirst());
        assembly.accept(1, chunks.getLast());

        assertArrayEquals(payload, assembly.assembled().toCompletableFuture().join().bytes());
    }

    @Test
    void oversizedRecordHeaderFailsBeforeTheLastChunk() throws IOException {
        var prefixBytes = new ByteArrayOutputStream();
        var prefix = CodedOutputStream.newInstance(prefixBytes);
        prefix.writeUInt64NoTag(ServiceWireValidator.BOUNDS.relocationRecordHeaderBytes + 1);
        prefix.flush();
        byte[] first = prefixBytes.toByteArray();
        var manifest = new ZLinkCanonicalRelocationProtocol.Manifest(first.length + 1, 2, 0);
        var assembly = new ZLinkRelocationPayloadTransfer.Assembler(manifest);

        assembly.accept(0, first);

        assertTrue(assembly.assembled().toCompletableFuture().isCompletedExceptionally());
        var rejection =
                assertThrows(
                        CompletionException.class,
                        () -> assembly.assembled().toCompletableFuture().join());
        assertTrue(rejection.getCause().getMessage().contains("relocation-record-header-size"));
    }

    private static byte[] relocationStream() throws IOException {
        var bytes = new ByteArrayOutputStream();
        var output = CodedOutputStream.newInstance(bytes);
        output.writeMessageNoTag(
                ServiceWireV1.RelocationRecordHeader.newBuilder()
                        .setRoot(
                                ServiceWireV1.RelocationStreamRoot.newBuilder()
                                        .setRelocation(
                                                ServiceWireV1.RelocationId.newBuilder()
                                                        .setHigh(1)
                                                        .setLow(2))
                                        .setObject(
                                                ServiceWireV1.RelocationObjectIdentity.newBuilder()
                                                        .setCase1(
                                                                ServiceWireV1
                                                                        .RelocationObjectIdentity
                                                                        .Case1.newBuilder()
                                                                        .setActorId("actor")
                                                                        .setActorObjectGeneration(3)
                                                                        .setExpectedAuthorityOwnerGeneration(
                                                                                4)))
                                        .setApplicationVersion(1))
                        .build());
        output.writeMessageNoTag(
                ServiceWireV1.RelocationRecordHeader.newBuilder()
                        .setApplicationState(
                                ServiceWireV1.RelocationParticipantApplicationState.newBuilder()
                                        .setParticipantId(1)
                                        .setApplicationState(
                                                ServiceWireV1.RelocationApplicationState
                                                        .getDefaultInstance()))
                        .setPayloadLength(STATE.length)
                        .build());
        output.writeRawBytes(STATE);
        output.flush();
        return bytes.toByteArray();
    }

    @Test
    void budgetAdmitsOneOversizedChunkWhenIdleAndReleasesTheWaiterOnTerminal() {
        var budget = new ZLinkRelocationPayloadTransfer.Budget(1024, 4, 4);
        var peer = systems.zlink.contracts.core.RoutingId.from(new byte[] {1});

        budget.acquire(peer, 8).toCompletableFuture().join();
        var waiting = budget.acquire(peer, 1).toCompletableFuture();
        assertFalse(waiting.isDone());
        budget.release(peer, 8);
        waiting.join();
    }
}
