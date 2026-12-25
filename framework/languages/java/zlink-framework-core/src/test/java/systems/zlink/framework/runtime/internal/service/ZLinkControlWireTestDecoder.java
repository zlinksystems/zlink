package systems.zlink.framework.runtime.internal.service;

import systems.zlink.contracts.core.RoutingId;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;

/** Decodes standalone command fixtures through shared production validation and projection. */
public final class ZLinkControlWireTestDecoder {
    private ZLinkControlWireTestDecoder() {}

    public static ZLinkServiceNodeDescriptor decodeAdmission(
            ZLinkServiceM6AWireCodec codec,
            byte[] frame,
            int expectedCommand,
            RoutingId sourceRoutingId) {
        var record = ZLinkServiceM6AWireCodec.decodeRecord(ByteBuffer.wrap(frame));
        if (record.getCommandCase().getNumber() != expectedCommand) {
            throw new ZLinkServiceWireException("unexpected admission command");
        }
        return codec.projectAdmission(record, sourceRoutingId);
    }

    public static ZLinkServiceM6BWireCodec.BoundSessionBind decodeBoundSessionBindHeader(
            ZLinkServiceM6BWireCodec codec, byte[] frame) {
        return codec.projectBoundSessionBind(
                requireControlRecord(
                                frame, ServiceWireV1.ServiceRecord.CommandCase.BOUND_SESSION_BIND)
                        .getBoundSessionBind());
    }

    public static ZLinkServiceM6BWireCodec.BoundSessionClose decodeBoundSessionClose(
            ZLinkServiceM6BWireCodec codec, byte[] frame) {
        return codec.projectBoundSessionClose(
                requireControlRecord(
                                frame, ServiceWireV1.ServiceRecord.CommandCase.BOUND_SESSION_CLOSE)
                        .getBoundSessionClose());
    }

    public static ZLinkServiceM6BWireCodec.BoundSessionReplaced decodeBoundSessionReplaced(
            ZLinkServiceM6BWireCodec codec, byte[] frame) {
        return codec.projectBoundSessionReplaced(
                requireControlRecord(
                                frame,
                                ServiceWireV1.ServiceRecord.CommandCase.BOUND_SESSION_REPLACED)
                        .getBoundSessionReplaced());
    }

    public static ZLinkServiceM6BWireCodec.UserSpotCreate decodeUserSpotCreateHeader(
            ZLinkServiceM6BWireCodec codec, byte[] frame) {
        var bytes = ZLinkServiceM6AWireCodec.serviceBytes(java.util.List.of(frame));
        return codec.projectUserSpotCreate(
                requireControlRecord(
                                frame, ServiceWireV1.ServiceRecord.CommandCase.USER_SPOT_CREATE)
                        .getUserSpotCreate(),
                bytes.payload());
    }

    public static ZLinkServiceM6BWireCodec.ActorCreate decodeActorCreateHeader(
            ZLinkServiceM6BWireCodec codec, byte[] frame) {
        var bytes = ZLinkServiceM6AWireCodec.serviceBytes(java.util.List.of(frame));
        return codec.projectActorCreate(
                requireControlRecord(frame, ServiceWireV1.ServiceRecord.CommandCase.ACTOR_CREATE)
                        .getActorCreate(),
                bytes.payload());
    }

    public static ZLinkServiceM6BWireCodec.UserSpotClose decodeUserSpotCloseHeader(
            ZLinkServiceM6BWireCodec codec, byte[] frame) {
        return codec.projectUserSpotClose(
                requireControlRecord(frame, ServiceWireV1.ServiceRecord.CommandCase.USER_SPOT_CLOSE)
                        .getUserSpotClose());
    }

    public static ZLinkServiceM6BWireCodec.SessionRelocationRoute decodeSessionRelocationRoute(
            ZLinkServiceM6BWireCodec codec, byte[] frame) {
        return codec.projectSessionRelocationRoute(
                requireControlRecord(
                                frame,
                                ServiceWireV1.ServiceRecord.CommandCase.SESSION_RELOCATION_ROUTE)
                        .getSessionRelocationRoute());
    }

    public static ZLinkServiceM6BWireCodec.SessionRelocationSeal decodeSessionRelocationSeal(
            ZLinkServiceM6BWireCodec codec, byte[] frame) {
        return codec.projectSessionRelocationSeal(
                requireControlRecord(
                                frame,
                                ServiceWireV1.ServiceRecord.CommandCase.SESSION_RELOCATION_SEAL)
                        .getSessionRelocationSeal());
    }

    public static ZLinkServiceM6BWireCodec.SessionRelocationSealed decodeSessionRelocationSealed(
            ZLinkServiceM6BWireCodec codec, byte[] frame) {
        return codec.projectSessionRelocationSealed(
                requireControlRecord(
                                frame,
                                ServiceWireV1.ServiceRecord.CommandCase.SESSION_RELOCATION_SEALED)
                        .getSessionRelocationSealed());
    }

    private static ServiceWireV1.ServiceRecord requireControlRecord(
            byte[] frame, ServiceWireV1.ServiceRecord.CommandCase expected) {
        var record = ZLinkServiceM6AWireCodec.decodeRecord(ByteBuffer.wrap(frame));
        if (record.getCommandCase() != expected) {
            throw new ZLinkServiceWireException("unexpected service command");
        }
        return record;
    }
}
