package systems.zlink.framework.runtime.internal.locations;

/** An object became ready after the isolation scan could have read its ID. The scan is repeated. */
public final class ZLinkIsolationScanOutdatedException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ZLinkIsolationScanOutdatedException() {
        super("The isolation scan is older than an object of this host", null, false, false);
    }
}
