package systems.zlink.framework.execution;

import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import zlink.framework.service.v1.ServiceWireV1;

public final class ZLinkSerialExecutionQueueTestAccess {
    private ZLinkSerialExecutionQueueTestAccess() {}

    public static WireRecord fixtureRecord(byte[] payload) {
        return new WireRecord(ServiceWireV1.FrozenRecord.getDefaultInstance(), payload);
    }

    public static Object activeRecord(ZLinkSerialExecutionQueue queue) {
        return queue.active;
    }

    public static Object relocationState(ZLinkSerialExecutionQueue queue) {
        return queue.relocation;
    }

    public static long nextSequence(ZLinkSerialExecutionQueue queue) {
        synchronized (queue) {
            return queue.nextSequence;
        }
    }

    public static boolean hasSharedGateWork(ZLinkSerialExecutionQueue queue) {
        return queue.sharedSpotGate() != null && queue.sharedSpotGate().hasQueuedWork();
    }

    public static void exhaustSequence(ZLinkSerialExecutionQueue queue) {
        synchronized (queue) {
            queue.nextSequence = Long.MAX_VALUE;
        }
    }

    /** Tells whether an accepted application entry waits in the queue, published or not. */
    public static boolean retainsApplication(ZLinkSerialExecutionQueue queue) {
        synchronized (queue) {
            return !queue.applicationPending.isEmpty()
                    || queue.publishedApplication != null && !queue.publishedApplication.isEmpty();
        }
    }

    /** Returns the number of accepted application entries waiting in the queue. */
    public static int pendingApplicationCount(ZLinkSerialExecutionQueue queue) {
        synchronized (queue) {
            int published =
                    queue.publishedApplication == null ? 0 : queue.publishedApplication.size();
            return queue.applicationPending.size() + published;
        }
    }
}
