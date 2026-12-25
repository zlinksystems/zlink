namespace Zlink.Framework.Runtime.Configuration;

// Also surfaces the MeshNode ROUTER option subset from the common .NET interface
// contract (server/languages/dotnet/interfaces/03-configuration-topology). Every
// member exposed by that mesh-node interface is kept in this configuration object.
internal sealed class ZLinkSocketConfig
    : IZLinkSocketConfig,
        IZLinkStreamSocketConfig,
        IZLinkMeshNodeSocketConfig
{
    internal const long DefaultMaxMessageSize = 16L * 1024L * 1024L;
    internal static readonly TimeSpan DefaultStreamLinger = TimeSpan.FromSeconds(1);
    internal const long DefaultStreamMaxMessageSize = 64L * 1024L;
    internal const int DefaultPeerWeight = 100;
    internal const int MaximumPeerWeight = 10_000;

    private int _weight = DefaultPeerWeight;

    public ZLinkSocketConfig(long defaultMaxMessageSize = DefaultMaxMessageSize)
    {
        MaxMessageSize = defaultMaxMessageSize;
    }

    public long MaxMessageSize { get; set; }

    internal ulong? ConfiguredSendHighWaterMark { get; private set; }

    internal ulong? ConfiguredReceiveHighWaterMark { get; private set; }

    public ulong SendHighWaterMark
    {
        get => ConfiguredSendHighWaterMark ?? 0;
        set => ConfiguredSendHighWaterMark = value;
    }

    public ulong ReceiveHighWaterMark
    {
        get => ConfiguredReceiveHighWaterMark ?? 0;
        set => ConfiguredReceiveHighWaterMark = value;
    }

    public int SendBufferSize { get; set; }

    public int ReceiveBufferSize { get; set; }

    public TimeSpan? Linger { get; set; } = TimeSpan.Zero;

    public TimeSpan? ReceiveTimeout { get; set; }

    public TimeSpan? ConnectTimeout { get; set; }

    public TimeSpan? HandshakeInterval { get; set; }

    public bool? IPv6 { get; set; }

    public bool? TcpNoDelay { get; set; }

    public bool? Immediate { get; set; }

    public int Weight
    {
        get => _weight;
        set
        {
            ValidatePeerWeight(value);
            _weight = value;
        }
    }

    internal static void ValidatePeerWeight(int value)
    {
        if (value is < 0 or > MaximumPeerWeight)
            throw new ZLinkConfigurationException(
                $"Weight must be between 0 and {MaximumPeerWeight}."
            );
    }
}

internal sealed class ZLinkRouteConfig : IZLinkRouteConfig
{
    public RoutingId RoutingId { get; set; }

    public bool RequireKnownPeer { get; set; }

    public bool AllowPeerHandover { get; set; }

    public bool EnablePeerProbe { get; set; }

    public RoutingId ConnectRoutingId { get; set; }
}

internal sealed class ZLinkOutboundRouteConfig : IZLinkOutboundRouteConfig
{
    public RoutingId RoutingId { get; set; }

    public bool ProbeRouterOnConnect { get; set; }
}
