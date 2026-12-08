package systems.zlink.framework.runtime.streams;

import systems.zlink.framework.configuration.ZLinkConnectTokenVerificationOptions;
import systems.zlink.framework.configuration.ZLinkStreamNodeBuilder;
import systems.zlink.framework.configuration.ZLinkStreamSocketConfig;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.runtime.internal.transport.ZLinkEndpointNotation;
import systems.zlink.framework.streams.ZLinkSession;

import java.time.Duration;

public final class StreamBuilders {
    private StreamBuilders() {}

    public static ZLinkStreamNodeBuilder streamNode(StreamNodeRegistration registration) {
        return streamNode(registration, "127.0.0.1", null);
    }

    public static ZLinkStreamNodeBuilder streamNode(
            StreamNodeRegistration registration, String bindHost, String advertiseHost) {
        return new StreamNode(registration, bindHost, advertiseHost);
    }

    private static final class StreamNode implements ZLinkStreamNodeBuilder {
        private final StreamNodeRegistration registration;
        private String bindHost;
        private Integer listenPort;

        private StreamNode(
                StreamNodeRegistration registration, String bindHost, String advertiseHost) {
            this.registration = registration;
            this.bindHost = bindHost;
            registration.setAdvertiseHost(advertiseHost);
        }

        @Override
        public ZLinkStreamNodeBuilder bind(String endpoint) {
            registration.bind(endpoint);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder setFallbackEndpoint(String endpoint) {
            registration.setFallbackEndpoint(endpoint);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder bind() {
            return bind(0);
        }

        @Override
        public ZLinkStreamNodeBuilder bind(int port) {
            if (port < 0 || port > 65_535) {
                throw new ZLinkConfigurationException(
                        "stream listen port must be between 0 and 65535");
            }
            listenPort = port;
            applyBind();
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder setBindHost(String host) {
            bindHost = requireHost(host, "bind host");
            applyBind();
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder setAdvertiseHost(String host) {
            registration.setAdvertiseHost(requireHost(host, "advertise host"));
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder heartbeat(Duration interval, Duration timeout) {
            registration.heartbeat(interval, timeout);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder idleTimeout(Duration timeout) {
            registration.idleTimeout(timeout);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder authenticationPacketName(String packetName) {
            registration.authenticationPacketName(packetName);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder maxConcurrentAuthentications(int limit) {
            registration.maxConcurrentAuthentications(limit);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder authenticationRetryDelay(Duration delay) {
            registration.authenticationRetryDelay(delay);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder connectTokenVerification(
                ZLinkConnectTokenVerificationOptions options) {
            registration.connectTokenVerification(options);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder admissionQueueEnabled(boolean enabled) {
            registration.admissionQueueEnabled(enabled);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder admissionQueueKey(String key) {
            registration.admissionQueueKey(key);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder admissionQueuePreviousKey(String key) {
            registration.admissionQueuePreviousKey(key);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder admissionQueueMeshName(String meshName) {
            registration.admissionQueueMeshName(meshName);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder admissionGlobalLimit(int limit) {
            registration.admissionGlobalLimit(limit);
            return this;
        }

        @Override
        public ZLinkStreamSocketConfig configureSocket() {
            return registration.socketConfig();
        }

        private void applyBind() {
            if (listenPort != null) {
                registration.replaceBind(
                        "tcp://"
                                + ZLinkEndpointNotation.bracketIpv6Host(bindHost)
                                + ":"
                                + listenPort);
            }
        }

        private static String requireHost(String host, String label) {
            if (host == null || host.isBlank()) {
                throw new ZLinkConfigurationException("stream " + label + " must not be empty");
            }
            return host;
        }

        @Override
        public ZLinkStreamNodeBuilder setTlsServer(String certificatePath, String keyPath) {
            registration.setTlsServer(certificatePath, keyPath, false);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder setTlsServer(
                String certificatePath, String keyPath, boolean requireClientCertificate) {
            registration.setTlsServer(certificatePath, keyPath, requireClientCertificate);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder registerSession(Class<? extends ZLinkSession> sessionType) {
            registration.registerSession(sessionType);
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder enableActorDispatch() {
            registration.enableActorDispatch();
            return this;
        }

        @Override
        public ZLinkStreamNodeBuilder addSessionPacketHandler(Class<?> handlerType) {
            registration.addSessionPacketHandler(handlerType);
            return this;
        }
    }
}
