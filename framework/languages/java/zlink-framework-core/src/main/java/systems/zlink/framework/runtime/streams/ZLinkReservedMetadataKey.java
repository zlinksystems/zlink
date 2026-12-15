package systems.zlink.framework.runtime.streams;

public final class ZLinkReservedMetadataKey {
    private ZLinkReservedMetadataKey() {}

    public static boolean isReserved(String key) {
        return key.startsWith("__zlink.") || key.startsWith("$zlink.");
    }
}
