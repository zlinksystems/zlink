package systems.zlink.stream.connector;

import systems.zlink.contracts.messaging.Message;

import java.util.Map;
import java.util.Objects;

final class ZLinkStreamConnectorPayloadCodec {
    private final ZLinkStreamConnectorConfiguration configuration;

    ZLinkStreamConnectorPayloadCodec(ZLinkStreamConnectorConfiguration configuration) {
        this.configuration = Objects.requireNonNull(configuration, "configuration");
    }

    ZLinkStreamEncodedPayload copy(ZLinkStreamEncodedPayload payload) {
        Objects.requireNonNull(payload, "payload");
        return new ZLinkStreamEncodedPayload(
                DefaultZLinkStreamConnector.validatePacketName(payload.packetName()),
                Message.from(payload.payload()),
                Map.copyOf(payload.metadata()),
                requireCodec(payload.codec()));
    }

    byte[] encode(ZLinkStreamEncodedPayload payload, boolean compress) {
        byte[] body = drainPayload(payload);
        if (!compress) {
            return body;
        }
        ZLinkStreamCompressionCodec codec = configuration.transport().compressionCodec();
        if (codec == null) {
            //  Common connector spec §8: with compression None a send that
            //  asks to compress fails. §9 files that under CompressionFailed
            //  because only this one send operation fails.
            throw ZLinkStreamException.of(
                    ZLinkStreamErrorCode.COMPRESSION_FAILED, "compression codec is not configured");
        }
        try {
            return codec.compress(body);
        } catch (ZLinkStreamException alreadyCoded) {
            throw alreadyCoded;
        } catch (RuntimeException failure) {
            throw ZLinkStreamException.of(
                    ZLinkStreamErrorCode.COMPRESSION_FAILED,
                    "stream payload compression failed",
                    failure);
        }
    }

    byte[] decode(ZLinkStreamWireProtocol.Header header, byte[] payload) {
        if ((header.flags() & ZLinkStreamWireProtocol.FLAG_PAYLOAD_COMPRESSED) == 0) {
            return payload;
        }
        ZLinkStreamCompressionCodec codec = configuration.transport().compressionCodec();
        if (codec == null) {
            //  Common connector spec §8: with compression None an inbound
            //  frame that carries the compressed flag is rejected as
            //  DecompressionFailed.
            throw ZLinkStreamException.of(
                    ZLinkStreamErrorCode.DECOMPRESSION_FAILED,
                    "compression codec is not configured");
        }
        try {
            return codec.decompress(payload);
        } catch (ZLinkStreamException alreadyCoded) {
            throw alreadyCoded;
        } catch (RuntimeException failure) {
            // The connector contract sets no decompression size limit, so OutOfMemoryError
            // propagates.
            throw ZLinkStreamException.of(
                    ZLinkStreamErrorCode.DECOMPRESSION_FAILED,
                    "stream payload decompression failed",
                    failure);
        }
    }

    static int toWireCodec(ZLinkStreamCodec codec) {
        return switch (Objects.requireNonNull(codec, "codec")) {
            case RAW -> ZLinkStreamWireProtocol.CODEC_RAW;
            case JSON -> ZLinkStreamWireProtocol.CODEC_JSON;
            case MESSAGE_PACK -> ZLinkStreamWireProtocol.CODEC_MESSAGE_PACK;
            case PROTOBUF -> ZLinkStreamWireProtocol.CODEC_PROTOBUF;
        };
    }

    static ZLinkStreamCodec fromWireCodec(int codec) {
        return switch (codec) {
            case ZLinkStreamWireProtocol.CODEC_RAW -> ZLinkStreamCodec.RAW;
            case ZLinkStreamWireProtocol.CODEC_JSON -> ZLinkStreamCodec.JSON;
            case ZLinkStreamWireProtocol.CODEC_MESSAGE_PACK -> ZLinkStreamCodec.MESSAGE_PACK;
            case ZLinkStreamWireProtocol.CODEC_PROTOBUF -> ZLinkStreamCodec.PROTOBUF;
            default -> throw new IllegalArgumentException("unknown stream codec");
        };
    }

    private static ZLinkStreamCodec requireCodec(ZLinkStreamCodec codec) {
        if (codec == null) {
            throw ZLinkStreamException.validationFailed("payload codec is required");
        }
        return codec;
    }

    private static byte[] drainPayload(ZLinkStreamEncodedPayload payload) {
        try {
            return payload.payload().toByteArray();
        } finally {
            payload.payload().close();
        }
    }
}
