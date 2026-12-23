package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.locations.ZLinkEndedOwnerFixture.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.InstanceRouteFence;
import systems.zlink.framework.runtime.locations.ZLinkEndedOwnerFixture;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;

/** Spot address messaging §4.1.1: the activation of an ended owner lease leaves the node. */
final class ZLinkEndedFirstActivationTest {
    private static final RoutingId HOST_RID = RoutingId.from("ended-lease-host");
    private static final String ID = "ended-first";

    @Test
    void anotherRequestStillClosesTheSpotThatTheFirstOneUnregistered() throws Exception {
        try (var host =
                new ZLinkEndedOwnerFixture()
                        .start(
                                HOST_RID,
                                mesh ->
                                        mesh.objects()
                                                .server()
                                                .addInstanceSpotFactory(
                                                        TYPE,
                                                        Room.class,
                                                        factory -> factory.disableRelocation()))) {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(host);
            var node = ZLinkFrameworkRuntimeTestAccess.meshNode(host, MESH);
            // Creates the Spot without a registration, as after the first request removed it.
            var prepared =
                    await(
                            spots.prepareInstanceSpotRelocation(
                                    MESH, Room.class, ID, 1, new byte[0]));
            var activation =
                    new ZLinkInstanceSpotActivation(
                            spots,
                            prepared.handlerInvoker,
                            prepared.spot(),
                            withoutCleanup(prepared.backendSpot),
                            prepared.context);
            activation.setAuthorityFence(
                    new InstanceRouteFence(
                            HOST_RID,
                            node.lifecycleGeneration(),
                            ID,
                            1,
                            "ended-owner",
                            1,
                            1,
                            "version"));
            spots.instanceSpotActivations.put(ID, activation);

            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    await(
                            spots.readInstanceSpotActivationTarget(
                                    ZLinkSpotRuntimeTestAccess.coldActivation(
                                            node, MESH, TYPE, ID))));
            assertFalse(spots.instanceSpotActivations.containsKey(ID));
            assertEquals(2, node.spotNode().createSpot(ID, 2).lifecycleGeneration());
        }
    }

    /** The second call comes from the cleanup of the activation, which stops there. */
    private static ZLinkBackendSpot withoutCleanup(ZLinkBackendSpot spot) {
        var closes = new AtomicInteger();
        return (ZLinkBackendSpot)
                Proxy.newProxyInstance(
                        ZLinkBackendSpot.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendSpot.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("closeInstanceSpot")
                                    && closes.getAndIncrement() > 0)
                                throw new IllegalStateException("cleanup stopped");
                            try {
                                return method.invoke(spot, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    public static final class Room implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Room(ZLinkInstanceSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkInstanceSpotContext context() {
            return context;
        }
    }
}
