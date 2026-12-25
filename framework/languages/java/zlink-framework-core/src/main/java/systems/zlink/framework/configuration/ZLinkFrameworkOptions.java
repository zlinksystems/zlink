package systems.zlink.framework.configuration;

import systems.zlink.framework.ZLinkHandlerFilter;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locations.ZLinkLocationOptions;

import java.time.Duration;
import java.util.concurrent.Executor;

public interface ZLinkFrameworkOptions {
    Duration defaultRequestTimeout();

    void setDefaultRequestTimeout(Duration timeout);

    Duration sessionReplacementCallbackTimeout();

    void setSessionReplacementCallbackTimeout(Duration timeout);

    ZLinkCodecRegistryBuilder codecs();

    void addHandlersFromPackageOf(Class<?> markerType);

    ZLinkMetadataPolicyBuilder configureMetadata();

    ZLinkMeshNodeBuilder addRouteMesh(String meshName);

    ClientServerChannelBuilder addClientServerChannel(String channelName);

    FanoutChannelBuilder addFanoutChannel(String channelName);

    ZLinkStreamNodeBuilder addStreamNode(String streamNodeName);

    void addLocationStore(ZLinkLocationStore store);

    void setApplicationVersion(long version);

    void setMaintenanceWave(String waveId);

    ZLinkLocationOptions configureLocations();

    ZLinkInboundDispatchOptions configureInboundDispatch();

    ZLinkNetworkOptions configureNetwork();

    void useFilter(Class<? extends ZLinkHandlerFilter> filterType);

    ZLinkDispatchOptions configureDispatch();

    ZLinkStreamCompressionBuilder configureStreamCompression();

    ZLinkWorkerOptions configureWorkers();

    void useVirtualThreadHandlers();

    void useHandlerExecutor(Executor executor);
}
