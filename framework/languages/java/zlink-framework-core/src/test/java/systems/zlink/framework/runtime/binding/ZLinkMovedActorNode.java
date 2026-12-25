package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.ActorMessage;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/** The node that receives one moved Actor, with its ordinary dispatch and its error reports. */
public final class ZLinkMovedActorNode implements AutoCloseable {
    private final Context context = Zlink.createContext();
    private final ZLinkJavaRawMeshNode node;
    private final ZLinkJavaRawSpotNode spots;
    private final Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
    private final Level previousLevel = logger.getLevel();
    private final List<String> records = new CopyOnWriteArrayList<>();
    private final Handler handler =
            new Handler() {
                @Override
                public void publish(LogRecord record) {
                    records.add(record.getMessage());
                }

                @Override
                public void flush() {}

                @Override
                public void close() {}
            };

    /** The payload of every message that the ordinary dispatch delivered to the Actor. */
    public final List<Integer> delivered = new CopyOnWriteArrayList<>();

    public ZLinkMovedActorNode(
            RoutingId rid,
            long lifecycle,
            String actorId,
            long objectGeneration,
            long ownerGeneration,
            long leaseGeneration) {
        var descriptor =
                new ZLinkServiceNodeDescriptor(
                        "mesh",
                        rid,
                        lifecycle,
                        1,
                        "inproc://" + rid,
                        List.of(),
                        ZLinkServiceNodeDescriptor.State.SERVING,
                        "default",
                        1,
                        List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                        ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                        1,
                        100,
                        100,
                        0,
                        0);
        node =
                new ZLinkJavaRawMeshNode(
                        "mesh",
                        System::currentTimeMillis,
                        System::nanoTime,
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5),
                        new ZLinkJavaRawServicePort(context),
                        Runnable::run,
                        null,
                        descriptor,
                        new ZLinkServiceTopologyRegistry(
                                descriptor, new ZLinkStateLane(Runnable::run)),
                        Map.of());
        node.setRoutingId(rid);
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        node.setDispatchErrorReporter(
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run));
        spots = (ZLinkJavaRawSpotNode) node.spotNode();
        ZLinkBackendActorRef actor;
        try (Message create = Message.from("create")) {
            actor = spots.createActor(actorId, objectGeneration, create);
        }
        spots.rememberActorAuthority(
                actor, ownerGeneration, leaseGeneration, spots.localNodeGeneration());
        spots.entrySpot()
                .onDispatchEvent(
                        info -> {
                            if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE)
                                return;
                            for (ZLinkBackendActorReceived message : info.actorMessages()) {
                                delivered.add((int) message.message().toByteArray()[0]);
                                message.close();
                            }
                        });
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(handler);
        logger.setLevel(Level.ALL);
    }

    public ZLinkInternalSpotNode spotNode() {
        return spots;
    }

    /** Receives one message as the node receives it from {@code source}. */
    public boolean receive(
            PeerAuthorityFence source,
            ActorMessage header,
            int value,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        var payload =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "Probe", "application/zlink-framework-json-v1", new byte[] {(byte) value});
        var part = Message.from(payload.payload());
        boolean accepted =
                spots.enqueueRemoteActor(
                        source,
                        header,
                        () ->
                                ZLinkServiceFrozenRecordCodec.encodeActor(
                                        source, source, header, Map.of(), payload),
                        List.of(part),
                        payload.contentType(),
                        payload.packetName(),
                        reply,
                        failure,
                        () -> {});
        if (!accepted) part.close();
        return accepted;
    }

    /** Takes the reports that were written since the last call. */
    public List<String> takeReports() {
        ZLinkTelemetryTestFence.awaitIdle();
        var taken = new ArrayList<>(records);
        records.clear();
        return taken;
    }

    @Override
    public void close() {
        ZLinkTelemetryTestFence.awaitIdle();
        logger.removeHandler(handler);
        logger.setLevel(previousLevel);
        node.close();
        context.close();
    }
}
