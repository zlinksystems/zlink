package systems.zlink.framework.runtime.internal.service;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec.ApplicationPayload;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.ActorRouteFence;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;

import java.io.IOException;
import java.util.List;

/** Adapts the generated command 36 codec to the mesh and Session runtime types. */
public final class ZLinkBoundSessionPushCodec {
    private static final ServiceWireCodec.DecoderContext CONTEXT =
            ZLinkServiceM6BWireCodec.generatedContext();

    private ZLinkBoundSessionPushCodec() {}

    public record Header(ActorRouteFence actor, long expectedBindingGeneration, int channel) {
        public Header(ActorRouteFence actor, long expectedBindingGeneration) {
            this(actor, expectedBindingGeneration, -1);
        }
    }

    public record Decoded(Header header, ApplicationPayload payload) {}

    public static List<byte[]> encode(Header header, ApplicationPayload payload) {
        var fence = header.actor();
        var actor = fence.actor();
        var wireFence =
                new ServiceWireCodec.ActorRouteFence(
                        new ServiceWireCodec.ActorRef(
                                new ServiceWireCodec.Text8(actor.actorId()),
                                new ServiceWireCodec.NonzeroU64(actor.generation())),
                        new ServiceWireCodec.Rid(actor.nodeRid().toBytes()),
                        new ServiceWireCodec.NonzeroU64(fence.targetNodeGeneration()),
                        new ServiceWireCodec.NonzeroU64(fence.authorityOwnerGeneration()),
                        new ServiceWireCodec.NonzeroU64(fence.ownerLeaseGeneration()));
        var wirePayload =
                new ServiceWireCodec.ApplicationPayloadEnvelopeV1(
                        new ServiceWireCodec.PacketName(payload.packetName()),
                        new ServiceWireCodec.ContentType(payload.contentType()),
                        new ServiceWireCodec.ApplicationPayloadBytes(payload.payload()));
        var command =
                new ServiceWireCodec.BoundSessionSendCommand(
                        header.channel() < 0 ? 0 : ServiceWireConstants.FLAG_UNRELIABLE,
                        wireFence,
                        new ServiceWireCodec.NonzeroU64(header.expectedBindingGeneration()),
                        header.channel() < 0 ? null : new ServiceWireCodec.U8(header.channel()),
                        wirePayload);
        try {
            return ServiceWireCodec.encodeCommandFrames(command, CONTEXT);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("invalid bound Session push", invalid);
        }
    }

    public static Decoded decode(List<byte[]> frames) {
        try {
            if (!(ServiceWireCodec.decodeCommand(frames, CONTEXT)
                    instanceof ServiceWireCodec.BoundSessionSendCommand command)) {
                throw new IllegalArgumentException("expected a bound Session push");
            }
            var fence = command.actor();
            var actor =
                    new ZLinkBackendActorRef(
                            RoutingId.from(fence.targetNodeRid().value()),
                            fence.actor().actorId().value(),
                            fence.actor().objectGeneration().value());
            var header =
                    new Header(
                            new ActorRouteFence(
                                    actor,
                                    fence.targetNodeGeneration().value(),
                                    fence.expectedAuthorityOwnerGeneration().value(),
                                    fence.expectedOwnerLeaseGeneration().value()),
                            command.expectedBindingGeneration().value(),
                            command.channel() == null ? -1 : command.channel().value());
            var payload = command.payload();
            return new Decoded(
                    header,
                    new ApplicationPayload(
                            payload.packetName().value(),
                            payload.contentType().value(),
                            payload.payload().value()));
        } catch (IOException invalid) {
            throw new IllegalArgumentException("invalid bound Session push", invalid);
        }
    }
}
