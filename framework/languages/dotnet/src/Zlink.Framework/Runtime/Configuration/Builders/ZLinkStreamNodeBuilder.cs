namespace Zlink.Framework.Runtime.Configuration.Builders;

internal sealed class ZLinkStreamNodeBuilder(ZLinkStreamNodeRegistration registration)
    : IZLinkStreamNodeBuilder
{
    public ZLinkConnectTokenVerificationOptions ConnectTokenVerification
    {
        get => registration.ConnectTokenVerification;
        set =>
            registration.ConnectTokenVerification =
                value ?? throw new ArgumentNullException(nameof(value));
    }

    public string? AuthenticationPacketName
    {
        get => registration.AuthenticationAdmission.PacketName;
        set =>
            registration.AuthenticationAdmission = registration.AuthenticationAdmission with
            {
                PacketName = value,
            };
    }

    public int MaxConcurrentAuthentications
    {
        get => registration.AuthenticationAdmission.Limit;
        set =>
            registration.AuthenticationAdmission = registration.AuthenticationAdmission with
            {
                Limit = value,
            };
    }

    public TimeSpan AuthenticationRetryDelay
    {
        get => registration.AuthenticationAdmission.RetryDelay;
        set =>
            registration.AuthenticationAdmission = registration.AuthenticationAdmission with
            {
                RetryDelay = value,
            };
    }

    public bool AdmissionQueueEnabled
    {
        get => registration.AdmissionQueue.Enabled;
        set => registration.AdmissionQueue = registration.AdmissionQueue with { Enabled = value };
    }

    public string? AdmissionQueueKey
    {
        get => registration.AdmissionQueue.Key;
        set => registration.AdmissionQueue = registration.AdmissionQueue with { Key = value };
    }

    public string? AdmissionQueuePreviousKey
    {
        get => registration.AdmissionQueue.PreviousKey;
        set =>
            registration.AdmissionQueue = registration.AdmissionQueue with { PreviousKey = value };
    }

    public int? AdmissionGlobalLimit
    {
        get => registration.AdmissionQueue.GlobalLimit;
        set =>
            registration.AdmissionQueue = registration.AdmissionQueue with { GlobalLimit = value };
    }

    public string? AdmissionQueueMeshName
    {
        get => registration.AdmissionQueue.MeshName;
        set => registration.AdmissionQueue = registration.AdmissionQueue with { MeshName = value };
    }

    public IZLinkStreamNodeBuilder Bind(string endpoint)
    {
        if (string.IsNullOrWhiteSpace(endpoint))
            throw new ZLinkConfigurationException("STREAM bind endpoint must not be empty.");

        registration.BindEndpoint = ZLinkEndpointNotation.NormalizeStreamBind(
            endpoint,
            registration.StreamNodeName
        );
        registration.ListenPort = null;
        return this;
    }

    public IZLinkStreamNodeBuilder SetFallbackEndpoint(string endpoint)
    {
        registration.FallbackEndpoint = ZLinkEndpointNotation.Normalize(endpoint);
        return this;
    }

    public IZLinkStreamNodeBuilder Bind(int port = 0)
    {
        if (port is < System.Net.IPEndPoint.MinPort or > System.Net.IPEndPoint.MaxPort)
            throw new ZLinkConfigurationException(
                $"STREAM bind port must be between {System.Net.IPEndPoint.MinPort} and {System.Net.IPEndPoint.MaxPort}."
            );
        registration.ListenPort = port;
        registration.BindEndpoint = null;
        return this;
    }

    public IZLinkStreamNodeBuilder SetBindHost(string bindHost)
    {
        registration.BindHost = ZLinkChannelEndpointBuilderSupport.Validate(
            bindHost,
            "STREAM bind host must not be empty."
        );
        return this;
    }

    public IZLinkStreamNodeBuilder SetAdvertiseHost(string advertiseHost)
    {
        registration.AdvertiseHost = ZLinkChannelEndpointBuilderSupport.Validate(
            advertiseHost,
            "STREAM advertise host must not be empty."
        );
        return this;
    }

    public IZLinkStreamNodeBuilder SetHeartbeat(TimeSpan interval, TimeSpan timeout)
    {
        if (interval <= TimeSpan.Zero)
            throw new ZLinkConfigurationException("STREAM heartbeat interval must be positive.");
        if (timeout <= TimeSpan.Zero)
            throw new ZLinkConfigurationException("STREAM heartbeat timeout must be positive.");
        if (timeout <= interval)
            throw new ZLinkConfigurationException(
                "STREAM heartbeat timeout must be greater than interval."
            );
        registration.HeartbeatInterval = interval;
        registration.HeartbeatTimeout = timeout;
        return this;
    }

    public IZLinkStreamNodeBuilder SetIdleTimeout(TimeSpan timeout)
    {
        if (timeout < TimeSpan.Zero)
            throw new ZLinkConfigurationException("STREAM idle timeout must not be negative.");
        registration.IdleTimeout = timeout;
        return this;
    }

    public IZLinkStreamNodeBuilder MaxMessageSize(long bytes)
    {
        registration.SocketConfig.MaxMessageSize = bytes;
        return this;
    }

    public IZLinkStreamSocketConfig ConfigureSocket() => registration.SocketConfig;

    public IZLinkStreamNodeBuilder EnableActorDispatch()
    {
        if (registration.ActorDispatchEnabled)
            throw new ZLinkConfigurationException(
                $"STREAM node '{registration.StreamNodeName}' already enabled actor dispatch."
            );

        registration.ActorDispatchEnabled = true;
        return this;
    }

    public IZLinkStreamNodeBuilder SetTlsServer(
        string certificatePath,
        string keyPath,
        bool requireClientCertificate = false
    )
    {
        if (string.IsNullOrWhiteSpace(certificatePath))
            throw new ZLinkConfigurationException("STREAM TLS certificate path must not be empty.");

        if (string.IsNullOrWhiteSpace(keyPath))
            throw new ZLinkConfigurationException("STREAM TLS key path must not be empty.");

        registration.TlsServer = new ZLinkStreamTlsServerRegistration(
            certificatePath,
            keyPath,
            requireClientCertificate
        );
        return this;
    }

    public IZLinkStreamNodeBuilder AddSession<TSession>()
        where TSession : class, IZLinkSession
    {
        if (registration.HeaderSessionType is not null)
            throw new ZLinkConfigurationException(
                $"STREAM node '{registration.StreamNodeName}' already has a stream session."
            );

        registration.HeaderSessionType = typeof(TSession);
        return this;
    }
}
