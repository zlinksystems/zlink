package MyGame;

import systems.zlink.framework.configuration.ZLinkFrameworkOptions;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.monitoring.ZLinkListenerKind;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public final class StartupSummary implements AutoCloseable {
    public record ListenerRef(ZLinkListenerKind kind, String name) {}

    private final String layout;
    private final String nodeId;
    private String storeKind = "unknown";
    private ZLinkLocationStore store;
    private boolean bootstrapMatchmaking;
    private final List<String> roles = new ArrayList<>();
    private final List<ListenerRef> listeners = new ArrayList<>();

    public StartupSummary(String layout, String nodeId) {
        this.layout = layout;
        this.nodeId = nodeId;
    }

    public String layout() {
        return layout;
    }

    public String nodeId() {
        return nodeId;
    }

    public String storeKind() {
        return storeKind;
    }

    public boolean bootstrapMatchmaking() {
        return bootstrapMatchmaking;
    }

    public void setBootstrapMatchmaking(boolean bootstrapMatchmaking) {
        this.bootstrapMatchmaking = bootstrapMatchmaking;
    }

    public List<String> roles() {
        return Collections.unmodifiableList(roles);
    }

    public List<ListenerRef> listeners() {
        return Collections.unmodifiableList(listeners);
    }

    public void useStore(ZLinkFrameworkOptions options, ZLinkLocationStore store) {
        this.store = store;
        this.storeKind = store instanceof ZLinkInMemoryLocationStore ? "in-memory" : "etcd";
        options.addLocationStore(store);
    }

    public void addRole(String role, ZLinkListenerKind listenerKind, String listenerName) {
        roles.add(role);
        if (listenerKind != null && listenerName != null) {
            listeners.add(new ListenerRef(listenerKind, listenerName));
        }
    }

    @Override
    public void close() throws Exception {
        if (store instanceof AutoCloseable closeable) {
            closeable.close();
        }
    }
}
