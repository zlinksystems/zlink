package systems.zlink.framework.runtime.internal.locations;

public interface ZLinkStoreCancellation {
    boolean isCancellationRequested();

    /** A Framework cancellation signal that also closes admission to new Store calls. */
    @FunctionalInterface
    interface Admission
            extends ZLinkStoreCancellation,
                    systems.zlink.framework.locationprovider.ZLinkStoreCancellation {}
}
