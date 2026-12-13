package systems.zlink.framework.runtime.internal.locations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.ExtensionRegistryLite;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.HexFormat;
import java.util.UUID;

public final class ZLinkCanonicalRelocationAuthorityStateCodecTestAccess {
    private ZLinkCanonicalRelocationAuthorityStateCodecTestAccess() {}

    public static byte[] goldenRoot(UUID relocation) {
        try {
            var fixture =
                    new ObjectMapper()
                            .readTree(
                                    Files.readString(
                                            ZLinkWireFiles.golden("relocation-envelope-v2.json")));
            var stream =
                    HexFormat.of()
                            .parseHex(fixture.path("canonical").get(0).path("streamHex").asText());
            var input = CodedInputStream.newInstance(stream);
            var header =
                    input.readMessage(
                            ServiceWireV1.RelocationRecordHeader.parser(),
                            ExtensionRegistryLite.getEmptyRegistry());
            var root =
                    header.getRoot().toBuilder()
                            .setRelocation(
                                    ServiceWireV1.RelocationId.newBuilder()
                                            .setHigh(relocation.getMostSignificantBits())
                                            .setLow(relocation.getLeastSignificantBits()));
            var changed = header.toBuilder().setRoot(root).build();
            var bytes = new ByteArrayOutputStream(stream.length);
            var output = CodedOutputStream.newInstance(bytes);
            output.writeMessageNoTag(changed);
            int consumed = input.getTotalBytesRead();
            output.writeRawBytes(stream, consumed, stream.length - consumed);
            output.flush();
            return bytes.toByteArray();
        } catch (IOException failure) {
            throw new IllegalStateException("Failed to read the v2 relocation fixture", failure);
        }
    }

    public static byte[] publish(
            byte[] authorityPayload,
            ZLinkAggregateRelocationCoordinator.Request request,
            ZLinkAuthorityGenerationTransition transition) {
        return ZLinkLegacyRelocationAuthorityFixture.publish(authorityPayload, request, transition);
    }

    public static ZLinkAuthorityPut sourcePhaseMutation(
            ZLinkAuthoritySnapshot snapshot,
            UUID relocationId,
            String phase,
            long applicationVersion,
            String expectedStoreVersion,
            boolean legacy,
            String digest) {
        if (!legacy) {
            var record =
                    ZLinkAuthorityRelocation.preparing(
                                    snapshot, snapshot, relocationId, digest, applicationVersion)
                            .json();
            record.put("phase", phase);
            record.withObjectProperty("coordinator")
                    .put("expectedStoreVersion", expectedStoreVersion);
            return ZLinkAuthorityPut.relocation(
                    snapshot.payload(), new ZLinkAuthorityRelocation(record));
        }
        var allocation = snapshot.allocation();
        var nodeRid = allocation.descriptor().rid();
        long nodeGeneration = allocation.descriptorLifecycleGeneration();
        boolean preparing = phase.equals("preparing");
        byte[] state =
                ZLinkLegacyRelocationAuthorityFixture.encodeState(
                        new ZLinkCanonicalRelocationAuthorityStateCodec.State(
                                relocationId.getMostSignificantBits(),
                                relocationId.getLeastSignificantBits(),
                                preparing ? 0 : 1,
                                0,
                                "relocation-reference",
                                0,
                                nodeRid,
                                nodeGeneration,
                                snapshot.ownerId(),
                                snapshot.ownerLeaseGeneration(),
                                RoutingId.from(new byte[0]),
                                0,
                                "",
                                0,
                                snapshot.ownerId(),
                                snapshot.ownerLeaseGeneration(),
                                nodeRid,
                                nodeGeneration,
                                expectedStoreVersion,
                                preparing ? 1 : 2,
                                applicationVersion,
                                0));
        return ZLinkAuthorityPut.relocation(
                ZLinkLegacyRelocationAuthorityFixture.withRelocationSlot(snapshot.payload(), state),
                null);
    }
}
