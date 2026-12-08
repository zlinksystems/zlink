package systems.zlink.framework.configuration;

import systems.zlink.framework.streams.ZLinkSession;

import java.time.Duration;

public interface ZLinkStreamNodeBuilder {
    ZLinkStreamNodeBuilder bind(String endpoint);

    ZLinkStreamNodeBuilder bind();

    ZLinkStreamNodeBuilder bind(int port);

    ZLinkStreamNodeBuilder setBindHost(String host);

    ZLinkStreamNodeBuilder setAdvertiseHost(String host);

    ZLinkStreamNodeBuilder heartbeat(Duration interval, Duration timeout);

    ZLinkStreamNodeBuilder idleTimeout(Duration timeout);

    ZLinkStreamNodeBuilder authenticationPacketName(String packetName);

    ZLinkStreamNodeBuilder maxConcurrentAuthentications(int limit);

    ZLinkStreamNodeBuilder authenticationRetryDelay(Duration delay);

    /** Adds the TLS or WSS listener used as the fallback for a UDP bind. */
    ZLinkStreamNodeBuilder setFallbackEndpoint(String endpoint);

    ZLinkStreamNodeBuilder connectTokenVerification(ZLinkConnectTokenVerificationOptions options);

    ZLinkStreamNodeBuilder admissionQueueEnabled(boolean enabled);

    ZLinkStreamNodeBuilder admissionQueueKey(String key);

    ZLinkStreamNodeBuilder admissionQueuePreviousKey(String key);

    ZLinkStreamNodeBuilder admissionQueueMeshName(String meshName);

    ZLinkStreamNodeBuilder admissionGlobalLimit(int limit);

    ZLinkStreamSocketConfig configureSocket();

    ZLinkStreamNodeBuilder setTlsServer(String certificatePath, String keyPath);

    ZLinkStreamNodeBuilder setTlsServer(
            String certificatePath, String keyPath, boolean requireClientCertificate);

    ZLinkStreamNodeBuilder registerSession(Class<? extends ZLinkSession> sessionType);

    ZLinkStreamNodeBuilder enableActorDispatch();

    ZLinkStreamNodeBuilder addSessionPacketHandler(Class<?> handlerType);
}
