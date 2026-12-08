package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

record ZLinkBoundSessionSendOptions(
        String defaultPacketName,
        Map<String, String> metadata,
        Optional<String> packetName,
        ZLinkStreamCodec codec,
        int unreliableChannel) {
    ZLinkBoundSessionSendOptions(
            String defaultPacketName, Map<String, String> metadata,
            Optional<String> packetName, ZLinkStreamCodec codec) {
        this(defaultPacketName, metadata, packetName, codec, -1);
    }

    static void validateChannel(int channel) {
        if (channel < 0 || channel > 255) {
            throw new IllegalArgumentException("Unreliable channel must be in [0, 255]");
        }
    }

    ZLinkBoundSessionSendOptions withUnreliableChannel(int channel) {
        validateChannel(channel);
        return new ZLinkBoundSessionSendOptions(defaultPacketName, metadata, packetName, codec, channel);
    }

    static ZLinkBoundSessionSendOptions create(String defaultPacketName, ZLinkStreamCodec codec) {
        return new ZLinkBoundSessionSendOptions(
                defaultPacketName, Map.of(), Optional.empty(), codec);
    }

    static ZLinkBoundSessionSendOptions createForPayload(
            ZLinkMessageSerializer serializer,
            Object payload,
            String defaultPacketName,
            ZLinkStreamCodec fallbackCodec) {
        return create(
                defaultPacketName,
                ZLinkPayloadEncoding.streamCodec(serializer, payload, fallbackCodec));
    }

    ZLinkBoundSessionSendOptions withPacketName(String packetName) {
        if (packetName == null || packetName.isBlank()) {
            throw new IllegalArgumentException("packetName is required");
        }
        return new ZLinkBoundSessionSendOptions(
                defaultPacketName, metadata, Optional.of(packetName), codec, unreliableChannel);
    }

    ZLinkBoundSessionSendOptions withMetadata(String key, String value) {
        Map<String, String> next = new HashMap<>(metadata);
        next.put(key, value);
        return new ZLinkBoundSessionSendOptions(
                defaultPacketName, Map.copyOf(next), packetName, codec, unreliableChannel);
    }

    ZLinkStreamHeader header() {
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.SEND,
                codec,
                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                Optional.empty(),
                packetName.orElse(defaultPacketName),
                metadata);
    }

    byte[] encodeFrame(Message payload) {
        return ZLinkStreamFrameCodec.encode(header(), payload.toByteArray());
    }
}
