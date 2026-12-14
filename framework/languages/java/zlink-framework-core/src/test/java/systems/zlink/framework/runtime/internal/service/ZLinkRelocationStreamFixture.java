package systems.zlink.framework.runtime.internal.service;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.IOException;
import java.util.zip.CRC32C;

public final class ZLinkRelocationStreamFixture {
    private ZLinkRelocationStreamFixture() {}

    /** Simulates the peer sending the manifest for a test-built stream. */
    public static ZLinkServiceRelocationEnvelopeCodec.StreamPayload receive(byte[] sent) {
        var crc = new CRC32C();
        crc.update(sent);
        var receiver =
                new ZLinkServiceRelocationEnvelopeCodec.StreamReader(sent.length, crc.getValue());
        receiver.push(sent);
        return receiver.finish();
    }

    public static ZLinkServiceRelocationEnvelopeCodec.Envelope decode(byte[] sent) {
        return receive(sent).envelope();
    }

    /** A nonempty stream for tests that exercise only the surrounding request. */
    public static ZLinkServiceRelocationEnvelopeCodec.StreamPayload placeholder() {
        try {
            var writer =
                    new ZLinkServiceRelocationEnvelopeCodec.Writer(
                            ServiceWireV1.RelocationId.newBuilder().setHigh(0).setLow(9).build(),
                            ServiceWireV1.RelocationObjectIdentity.newBuilder()
                                    .setCase1(
                                            ServiceWireV1.RelocationObjectIdentity.Case1
                                                    .newBuilder()
                                                    .setActorId("placeholder")
                                                    .setActorObjectGeneration(1)
                                                    .setExpectedAuthorityOwnerGeneration(1))
                                    .build(),
                            1);
            writer.writeApplicationState(1, false, null);
            return writer.finishPayload();
        } catch (IOException failure) {
            throw new AssertionError(failure);
        }
    }
}
