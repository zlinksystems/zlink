package systems.zlink.framework.runtime.streams;

import io.netty.util.NetUtil;

import systems.zlink.framework.configuration.ZLinkConnectTokenVerificationOptions;
import systems.zlink.framework.configuration.ZLinkStreamSocketConfig;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.runtime.internal.transport.ZLinkEndpointNotation;
import systems.zlink.framework.runtime.internal.transport.ZLinkListenerIdentity;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;
import systems.zlink.framework.streams.ZLinkSession;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public final class StreamNodeRegistration {
    private final String name;
    private Duration heartbeatInterval = Duration.ofSeconds(1);
    private Duration heartbeatTimeout = Duration.ofSeconds(5);
    private Duration idleTimeout = Duration.ZERO;
    private String authenticationPacketName;
    private ZLinkConnectTokenVerificationOptions connectTokenVerification;
    private Integer maxConcurrentAuthentications;
    private boolean admissionQueueEnabled;
    private String admissionQueueKey;
    private String admissionQueuePreviousKey;
    private String admissionQueueMeshName;
    private Integer admissionGlobalLimit;
    private Duration authenticationRetryDelay = Duration.ofMillis(500);
    private final List<String> bindEndpoints = new ArrayList<>();
    private String fallbackEndpoint;
    private String advertiseHost;
    private TlsServerRegistration tlsServer;
    private Class<? extends ZLinkSession> sessionType;
    private boolean actorDispatchEnabled;
    private final StreamSocketConfig socketConfig = new StreamSocketConfig();
    private final List<Class<?>> sessionPacketHandlers = new ArrayList<>();

    public StreamNodeRegistration(String name) {
        this.name = name;
    }

    public Duration heartbeatInterval() {
        return heartbeatInterval;
    }

    public Duration heartbeatTimeout() {
        return heartbeatTimeout;
    }

    public Duration idleTimeout() {
        return idleTimeout;
    }

    void heartbeat(Duration interval, Duration timeout) {
        if (interval == null || interval.isZero() || interval.isNegative())
            throw new ZLinkConfigurationException("STREAM heartbeat interval must be positive.");
        if (timeout == null || timeout.isZero() || timeout.isNegative())
            throw new ZLinkConfigurationException("STREAM heartbeat timeout must be positive.");
        if (timeout.compareTo(interval) <= 0)
            throw new ZLinkConfigurationException(
                    "STREAM heartbeat timeout must be greater than interval.");
        heartbeatInterval = interval;
        heartbeatTimeout = timeout;
    }

    void idleTimeout(Duration timeout) {
        if (timeout == null || timeout.isNegative())
            throw new ZLinkConfigurationException("STREAM idle timeout must not be negative.");
        idleTimeout = timeout;
    }

    void authenticationPacketName(String packetName) {
        authenticationPacketName = packetName;
    }

    void connectTokenVerification(ZLinkConnectTokenVerificationOptions options) {
        connectTokenVerification = Objects.requireNonNull(options, "options");
    }

    ZLinkConnectTokenVerificationOptions connectTokenVerification() {
        return connectTokenVerification;
    }

    void maxConcurrentAuthentications(int limit) {
        maxConcurrentAuthentications = limit;
    }

    void authenticationRetryDelay(Duration delay) {
        authenticationRetryDelay = delay;
    }

    void admissionQueueEnabled(boolean value) {
        admissionQueueEnabled = value;
    }

    void admissionQueueKey(String value) {
        admissionQueueKey = value;
    }

    void admissionQueuePreviousKey(String value) {
        admissionQueuePreviousKey = value;
    }

    void admissionQueueMeshName(String value) {
        admissionQueueMeshName = value;
    }

    void admissionGlobalLimit(int value) {
        admissionGlobalLimit = value;
    }

    ZLinkStreamAuthenticationAdmission.Settings authenticationAdmission(int processors) {
        if (authenticationPacketName != null
                && (authenticationPacketName.isBlank()
                        || authenticationPacketName.getBytes(StandardCharsets.UTF_8).length
                                > ZLinkStreamHeader.MAX_PACKET_NAME_BYTES)) {
            throw new ZLinkConfigurationException(
                    "AuthenticationPacketName must be a valid STREAM packet name.");
        }
        int limit =
                maxConcurrentAuthentications == null
                        ? (int) Math.min(Integer.MAX_VALUE, (long) processors * 8)
                        : maxConcurrentAuthentications;
        if (limit < 1) {
            throw new ZLinkConfigurationException(
                    "MaxConcurrentAuthentications must be in 1..2147483647.");
        }
        if (authenticationRetryDelay == null
                || authenticationRetryDelay.compareTo(Duration.ofMillis(1)) < 0
                || authenticationRetryDelay.compareTo(Duration.ofMillis(Integer.MAX_VALUE)) > 0
                || authenticationRetryDelay.getNano() % 1_000_000 != 0) {
            throw new ZLinkConfigurationException(
                    "AuthenticationRetryDelay must be a whole number of milliseconds in"
                            + " 1..2147483647.");
        }
        return new ZLinkStreamAuthenticationAdmission.Settings(
                authenticationPacketName,
                limit,
                (int) authenticationRetryDelay.toMillis(),
                admissionQueueSettings());
    }

    private ZLinkStreamAuthenticationAdmission.QueueSettings admissionQueueSettings() {
        if (!admissionQueueEnabled) {
            return null;
        }
        if (authenticationPacketName == null) {
            throw new ZLinkConfigurationException(
                    "AuthenticationPacketName is required when the STREAM admission queue is"
                            + " enabled.");
        }
        int nameBytes = name.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        if (nameBytes < 1 || nameBytes > 255) {
            throw new ZLinkConfigurationException(
                    "The STREAM registration name must be 1..255 UTF-8 bytes when the admission"
                            + " queue is enabled.");
        }
        ZLinkAdmissionTickets.validateKey(admissionQueueKey, "AdmissionQueueKey");
        if (admissionQueuePreviousKey != null) {
            ZLinkAdmissionTickets.validateKey(
                    admissionQueuePreviousKey, "AdmissionQueuePreviousKey");
        }
        if (admissionGlobalLimit != null && admissionGlobalLimit < 1) {
            throw new ZLinkConfigurationException("AdmissionGlobalLimit must be in 1..2147483647.");
        }
        return new ZLinkStreamAuthenticationAdmission.QueueSettings(
                admissionQueueKey,
                admissionQueuePreviousKey,
                admissionQueueMeshName,
                admissionGlobalLimit);
    }

    /**
     * Registers the admission queue Instance Spot type on the Object server nodes of the queue
     * RouteMesh (Authentication Admission §3.5.1) when the queue is enabled.
     */
    public static void registerAdmissionQueueSpots(
            List<StreamNodeRegistration> registrations, List<MeshNodeRegistration> meshNodes) {
        if (registrations.isEmpty()) {
            return;
        }
        var queue = ZLinkStreamAuthenticationAdmission.settings(registrations, meshNodes).queue();
        if (queue == null) {
            return;
        }
        for (MeshNodeRegistration mesh : meshNodes) {
            if (mesh.meshName().equals(queue.meshName())) {
                mesh.registerInternalInstanceSpot(
                        ZLinkAdmissionQueueMessages.SPOT_TYPE, ZLinkAdmissionQueueSpot.class);
            }
        }
    }

    public static void validateAuthenticationAdmission(
            List<StreamNodeRegistration> registrations, List<MeshNodeRegistration> meshNodes) {
        if (!registrations.isEmpty()) {
            ZLinkStreamAuthenticationAdmission.settings(registrations, meshNodes);
        }
    }

    public String name() {
        return name;
    }

    public String bindEndpoint() {
        return bindEndpoints.isEmpty() ? null : bindEndpoints.get(0);
    }

    public List<String> bindEndpoints() {
        return List.copyOf(bindEndpoints);
    }

    String fallbackEndpoint() {
        return fallbackEndpoint;
    }

    void setFallbackEndpoint(String endpoint) {
        fallbackEndpoint =
                ZLinkEndpointNotation.normalize(Objects.requireNonNull(endpoint, "endpoint"));
    }

    boolean bindsUdp() {
        return bindEndpoints.stream().anyMatch(StreamNodeRegistration::isUdpEndpoint);
    }

    static boolean isUdpEndpoint(String endpoint) {
        return endpoint.regionMatches(true, 0, "udp://", 0, "udp://".length());
    }

    public Class<? extends ZLinkSession> sessionType() {
        return sessionType;
    }

    java.util.Map<String, String> metricTags() {
        return tlsServer == null ? PLAIN_METRIC_TAGS : TLS_METRIC_TAGS;
    }

    private static final java.util.Map<String, String> PLAIN_METRIC_TAGS =
            java.util.Map.of(
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Tag
                            .TRANSPORT
                            .wire(),
                    "tcp");
    private static final java.util.Map<String, String> TLS_METRIC_TAGS =
            java.util.Map.of(
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Tag
                            .TRANSPORT
                            .wire(),
                    "tls");

    public TlsServerRegistration tlsServer() {
        return tlsServer;
    }

    public List<Class<?>> sessionPacketHandlers() {
        return List.copyOf(sessionPacketHandlers);
    }

    public boolean actorDispatchEnabled() {
        return actorDispatchEnabled;
    }

    public ZLinkStreamSocketConfig socketConfig() {
        return socketConfig;
    }

    public List<Class<?>> applicationTypes() {
        List<Class<?>> types = new ArrayList<>();
        if (sessionType != null) {
            types.add(sessionType);
        }
        types.addAll(sessionPacketHandlers);
        return List.copyOf(types);
    }

    void bind(String endpoint) {
        if (endpoint == null || endpoint.isBlank()) {
            throw new ZLinkConfigurationException("stream bind endpoint is required: " + name);
        }
        bindEndpoints.add(ZLinkEndpointNotation.normalize(endpoint));
    }

    void replaceBind(String endpoint) {
        bindEndpoints.clear();
        bind(endpoint);
    }

    void setAdvertiseHost(String host) {
        advertiseHost = host;
    }

    public String advertisedEndpoint(String actualEndpoint) {
        return ZLinkListenerIdentity.advertisedEndpoint(actualEndpoint, advertiseHost);
    }

    void setTlsServer(String certificatePath, String keyPath, boolean requireClientCertificate) {
        if (certificatePath == null || certificatePath.isBlank()) {
            throw new ZLinkConfigurationException(
                    "stream TLS certificate path is required: " + name);
        }
        if (keyPath == null || keyPath.isBlank()) {
            throw new ZLinkConfigurationException("stream TLS key path is required: " + name);
        }
        tlsServer = new TlsServerRegistration(certificatePath, keyPath, requireClientCertificate);
    }

    void registerSession(Class<? extends ZLinkSession> type) {
        if (type == null) {
            throw new ZLinkConfigurationException("session type is required: " + name);
        }
        if (sessionType != null) {
            throw new ZLinkConfigurationException(
                    "stream node registers multiple sessions: " + name);
        }
        sessionType = type;
    }

    void enableActorDispatch() {
        actorDispatchEnabled = true;
    }

    public void addSessionPacketHandler(Class<?> handlerType) {
        if (handlerType == null) {
            throw new ZLinkConfigurationException(
                    "session packet handler type is required: " + name);
        }
        if (sessionPacketHandlers.contains(handlerType)) {
            return;
        }
        sessionPacketHandlers.add(handlerType);
    }

    public void validate(List<MeshNodeRegistration> meshNodes) {
        validateConnectTokenVerification();
        validateUdp();
        if (bindEndpoints.isEmpty()) {
            throw new ZLinkConfigurationException("stream node bind endpoint is required: " + name);
        }
        if (sessionType == null) {
            throw new ZLinkConfigurationException("stream node session type is required: " + name);
        }
        if (actorDispatchEnabled && meshNodes.isEmpty()) {
            throw new ZLinkConfigurationException(
                    "stream actor dispatch requires a configured RouteMesh: " + name);
        }
    }

    private void validateUdp() {
        if (!bindsUdp()) {
            if (fallbackEndpoint != null) {
                throw new ZLinkConfigurationException(
                        "STREAM fallback requires a UDP bind: " + name);
            }
            return;
        }
        for (String endpoint : bindEndpoints) {
            if (isUdpEndpoint(endpoint) && !validEndpoint(endpoint, 0, true)) {
                throw new ZLinkConfigurationException(
                        "STREAM UDP bind requires a host and port: " + name);
            }
        }
        if (fallbackEndpoint == null
                || !(fallbackEndpoint.startsWith("tls://") || fallbackEndpoint.startsWith("wss://"))
                || !validEndpoint(fallbackEndpoint, 1, false)) {
            throw new ZLinkConfigurationException(
                    "STREAM UDP requires a TLS or WSS fallback: " + name);
        }
        if (bindEndpoints.contains(fallbackEndpoint)) {
            throw new ZLinkConfigurationException(
                    "STREAM fallback is also an explicit bind: " + name);
        }
        if (tlsServer == null) {
            throw new ZLinkConfigurationException(
                    "STREAM UDP fallback requires TLS server settings: " + name);
        }
        if (connectTokenVerification == null || !connectTokenVerification.enabled()) {
            throw new ZLinkConfigurationException(
                    "STREAM UDP requires connect token verification: " + name);
        }
    }

    private static boolean validEndpoint(String endpoint, int minimumPort, boolean addressOnly) {
        try {
            String address =
                    addressOnly && endpoint.startsWith("udp://*:")
                            ? "udp://0.0.0.0:" + endpoint.substring("udp://*:".length())
                            : endpoint;
            var uri = java.net.URI.create(address);
            return uri.getHost() != null
                    && uri.getPort() >= minimumPort
                    && uri.getPort() <= 65535
                    && uri.getRawUserInfo() == null
                    && uri.getRawQuery() == null
                    && uri.getRawFragment() == null
                    && (!addressOnly || uri.getRawPath().isEmpty());
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private void validateConnectTokenVerification() {
        var options = connectTokenVerification;
        if (options == null || !options.enabled()) {
            return;
        }
        byte[] key = options.key();
        byte[] previousKey = options.previousKey();
        boolean validKeys;
        try {
            validKeys =
                    key != null
                            && key.length == ZLinkUdpConnectTokenOpener.KEY_BYTES
                            && (previousKey == null
                                    || previousKey.length == ZLinkUdpConnectTokenOpener.KEY_BYTES);
        } finally {
            if (key != null) java.util.Arrays.fill(key, (byte) 0);
            if (previousKey != null) java.util.Arrays.fill(previousKey, (byte) 0);
        }
        if (!validKeys
                || options.protocolId() == null
                || options.protocolId().isEmpty()
                || !isCanonicalSpotAddress(options.spotAddress())) {
            throw new ZLinkConfigurationException(
                    "STREAM node has invalid connect token verification settings: " + name);
        }
        if (authenticationPacketName == null) {
            throw new ZLinkConfigurationException(
                    "AuthenticationPacketName is required for STREAM connect token verification: "
                            + name);
        }
    }

    private static boolean isCanonicalSpotAddress(String address) {
        if (address == null) return false;
        int separator = address.lastIndexOf(':');
        if (separator <= 0) return false;

        String host = address.substring(0, separator);
        String portText = address.substring(separator + 1);
        int port;
        try {
            port = Integer.parseInt(portText);
        } catch (NumberFormatException ignored) {
            return false;
        }
        if (port <= 0 || port > 65535 || !portText.equals(Integer.toString(port))) return false;

        if (host.startsWith("[") && host.endsWith("]")) {
            String literal = host.substring(1, host.length() - 1);
            if (!NetUtil.isValidIpV6Address(literal)) return false;
            int scope = literal.indexOf('%');
            if (scope >= 0) {
                String id = literal.substring(scope + 1);
                try {
                    long scopeId = Long.parseUnsignedLong(id);
                    if (scopeId == 0
                            || scopeId > 0xffff_ffffL
                            || !id.equals(Long.toString(scopeId))) {
                        return false;
                    }
                } catch (NumberFormatException ignored) {
                    return false;
                }
                literal = literal.substring(0, scope);
            }
            return literal.equals(NetUtil.toAddressString(NetUtil.getByName(literal), true));
        }
        byte[] ip =
                NetUtil.isValidIpV4Address(host)
                        ? NetUtil.createByteArrayFromIpAddressString(host)
                        : null;
        return ip != null && host.equals(NetUtil.bytesToIpAddress(ip));
    }

    /** Validates the finite listener bound required by a process-wide HWM. */
    private static final class StreamSocketConfig implements ZLinkStreamSocketConfig {
        private long maxMessageSize = 64L * 1024L;

        @Override
        public long maxMessageSize() {
            return maxMessageSize;
        }

        @Override
        public void setMaxMessageSize(long value) {
            if (value < 0) {
                throw new ZLinkConfigurationException(
                        "MaxMessageSize must be zero or a positive byte count.");
            }
            maxMessageSize = value;
        }
    }

    public record TlsServerRegistration(
            String certificatePath, String keyPath, boolean requireClientCertificate) {}
}
