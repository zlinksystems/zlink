using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkChannelBundleFactory(ZLinkFrameworkRegistration registration)
{
    public async ValueTask<ZLinkChannelRuntimeBundle> CreateClientServerClientBundleAsync(
        ZLinkFrameworkComponentState state,
        string channelName,
        ZLinkChannelRegistration channel
    )
    {
        IDealerSocket? dealer = null;
        ZLinkChannelRuntimeBundle? bundle = null;
        try
        {
            dealer = state.Context.CreateDealerSocket();
            ApplySocketConfig(dealer.Options, channel.Client!.SocketConfig);
            dealer.Options.Probe = true;
            bundle = new ZLinkChannelRuntimeBundle(
                dealer,
                dealer.Connect,
                dealer.Disconnect,
                socketRole: "client"
            );

            bundle.OwnManualConnectionAttachment(
                channel.Client.ManualConnections.Attach(
                    bundle.ConnectManual,
                    bundle.DisconnectManual
                )
            );
            return bundle;
        }
        catch (Exception initializationFailure)
        {
            await ThrowAfterCleanupAsync(initializationFailure, bundle, dealer)
                .ConfigureAwait(false);
            throw new InvalidOperationException(
                "Unreachable after startup cleanup failure propagation."
            );
        }
    }

    public async ValueTask<ZLinkChannelRuntimeBundle> CreateClientServerServerBundleAsync(
        ZLinkFrameworkComponentState state,
        string channelName,
        ZLinkChannelRegistration channel
    )
    {
        IRouterSocket? router = null;
        ZLinkChannelRuntimeBundle? bundle = null;
        IAsyncDisposable? receiveFlowRegistration = null;
        try
        {
            router = state.Context.CreateRouterSocket();
            var serverRid = channel.Server!.ServerRid;
            router.SetRoutingId(serverRid);
            ApplySocketConfig(router.Options, channel.Server!.SocketConfig);
            ApplyClientServerTcpLiveness(router.Options);
            router.Options.PeerWeight = channel.Server.SocketConfig.Weight;
            router.Options.Mandatory = true;
            router.Options.Handover = true;
            receiveFlowRegistration = await state
                .ApplicationJobQueue.RegisterReceiveFlowSocketAsync(router)
                .ConfigureAwait(false);
            router.Bind(
                ZLinkNetworkEndpointResolver.Bind(
                    explicitEndpoint: null,
                    channel.Server.ListenPort,
                    channel.Server.BindHost,
                    registration.NetworkOptions
                )
            );
            var actualEndpoint = router.Options.LastEndpoint;
            var identity = new ZLinkClientServerServerIdentity(
                channelName,
                serverRid,
                CreateLifecycleGeneration(),
                ZLinkTransportSecurityIdentity.Plaintext,
                channel.Server.SocketConfig.Weight,
                ZLinkClientServerControlProtocol.NormalizeMaximumMessageBytes(
                    channel.Server.SocketConfig.MaxMessageSize
                ),
                ZLinkNetworkEndpointResolver.Advertise(
                    actualEndpoint,
                    channel.Server.AdvertiseHost,
                    channel.Server.BindHost,
                    registration.NetworkOptions
                ),
                registration.TimeProvider,
                state.ErrorSink
            );
            bundle = new ZLinkChannelRuntimeBundle(
                router,
                localRid: serverRid,
                socketRole: "server",
                clientServerServer: identity,
                receiveFlowRegistration: receiveFlowRegistration
            );
            receiveFlowRegistration = null;
            return bundle;
        }
        catch (Exception initializationFailure)
        {
            await ThrowAfterCleanupAsync(
                    initializationFailure,
                    bundle,
                    router,
                    receiveFlowRegistration
                )
                .ConfigureAwait(false);
            throw new InvalidOperationException(
                "Unreachable after startup cleanup failure propagation."
            );
        }
    }

    public async ValueTask<ZLinkChannelRuntimeBundle> CreateSubscriberBundleAsync(
        ZLinkFrameworkComponentState state,
        string channelName,
        ZLinkChannelRegistration channel
    )
    {
        ISubSocket? subscriber = null;
        ZLinkChannelRuntimeBundle? bundle = null;
        try
        {
            subscriber = state.Context.CreateSubscriberSocket();
            ApplySocketConfig(subscriber.Options, channel.Subscriber!.SocketConfig);
            RoutingId localRid = default;
            if (channel.RoutingId.Size > 0)
            {
                localRid = ZLinkRoutingIdPolicy.Derive(channel.RoutingId, "sub");
                // SUB has no addressable routing-id socket option. Keep the allocated identity
                // in the framework bundle for tracking and diagnostics; it is not a publish
                // destination and therefore is not written to the native socket.
            }

            ZLinkFanoutSubscriptionPolicy.Apply(subscriber, channel.Subscriber.Topics);
            bundle = new ZLinkChannelRuntimeBundle(
                subscriber,
                subscriber.Connect,
                subscriber.Disconnect,
                localRid: localRid,
                socketRole: "sub"
            );

            if (channel.Subscriber.AcquisitionMode == ZLinkPeerAcquisitionMode.Manual)
                bundle.OwnManualConnectionAttachment(
                    channel.Subscriber.ManualConnections.Attach(
                        bundle.ConnectManual,
                        bundle.DisconnectManual
                    )
                );

            return bundle;
        }
        catch (Exception initializationFailure)
        {
            await ThrowAfterCleanupAsync(initializationFailure, bundle, subscriber)
                .ConfigureAwait(false);
            throw new InvalidOperationException(
                "Unreachable after startup cleanup failure propagation."
            );
        }
    }

    public async ValueTask<ZLinkChannelRuntimeBundle> CreatePublisherBundleAsync(
        ZLinkFrameworkComponentState state,
        string channelName,
        ZLinkChannelRegistration channel
    )
    {
        IPubSocket? publisher = null;
        ZLinkChannelRuntimeBundle? bundle = null;
        try
        {
            publisher = state.Context.CreatePublisherSocket();
            ApplyPublisherSocketConfig(publisher.Options, channel);
            var publisherRegistration =
                channel.Publisher
                ?? throw new InvalidOperationException(
                    "Publisher registration is required to create its socket."
                );
            var localRid = ResolvePublisherRid(channelName, publisherRegistration);
            publisher.Bind(ResolvePublisherBindEndpoint(publisherRegistration));
            var publisherIdentity = new ZLinkFanoutPublisherIdentity(
                channelName,
                localRid,
                CreateLifecycleGeneration(),
                ZLinkNetworkEndpointResolver.Advertise(
                    publisher.Options.LastEndpoint,
                    publisherRegistration.AdvertiseHost,
                    publisherRegistration.BindHost,
                    registration.NetworkOptions
                )
            );
            bundle = new ZLinkChannelRuntimeBundle(
                socket: publisher,
                localRid: localRid,
                socketRole: "pub",
                fanoutPublisher: publisherIdentity
            );

            return bundle;
        }
        catch (Exception initializationFailure)
        {
            await ThrowAfterCleanupAsync(initializationFailure, bundle, publisher)
                .ConfigureAwait(false);
            throw new InvalidOperationException(
                "Unreachable after startup cleanup failure propagation."
            );
        }
    }

    private static RoutingId ResolvePublisherRid(
        string channelName,
        ZLinkChannelPublisherCapabilityRegistration publisher
    )
    {
        if (publisher.FixedRoutingId.Size > 0)
            return publisher.FixedRoutingId;
        return ZLinkFanoutRoutingIdPolicy.Create(publisher.RoutingIdPrefix ?? channelName);
    }

    private string ResolvePublisherBindEndpoint(
        ZLinkChannelPublisherCapabilityRegistration publisher
    ) =>
        ZLinkNetworkEndpointResolver.Bind(
            publisher.BindEndpoint,
            publisher.ListenPort,
            publisher.BindHost,
            registration.NetworkOptions
        );

    internal static void ApplySocketConfig(CommonSocketOptions socket, IZLinkSocketConfig config)
    {
        ZLinkBackendSocketOptionsMapper.Apply(socket, config);
    }

    // Spec 05-transport-liveness §3.1: ClientServer uses Core TCP keepalive
    // (idle 5s, interval 5s, count 2) and TCP_MAXRT (15s) instead of framework probes.
    internal static void ApplyClientServerTcpLiveness(CommonSocketOptions socket)
    {
        socket.TcpKeepAlive = 1;
        socket.TcpKeepAliveIdleSeconds = 5;
        socket.TcpKeepAliveIntervalSeconds = 5;
        socket.TcpKeepAliveCount = 2;
        socket.TcpMaxRetransmitTimeout = 15_000;
    }

    internal static void ApplyPublisherSocketConfig(
        PubSocketOptions socket,
        ZLinkChannelRegistration channel
    )
    {
        socket.Linger = TimeSpan.Zero;
        socket.SendTimeout = channel.PublisherSendTimeout ?? ZLinkFanoutSendTimeout.Default;
        socket.NoDrop = channel.PublisherNoDrop.GetValueOrDefault();
    }

    private static ulong CreateLifecycleGeneration()
    {
        Span<byte> bytes = stackalloc byte[sizeof(ulong)];
        ulong value;
        do
        {
            System.Security.Cryptography.RandomNumberGenerator.Fill(bytes);
            value = System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(bytes);
        } while (value is 0 or > long.MaxValue);
        return value;
    }

    private static async ValueTask ThrowAfterCleanupAsync(
        Exception initializationFailure,
        IAsyncDisposable? composite,
        IAsyncDisposable? standalone,
        IAsyncDisposable? receiveFlowRegistration = null
    )
    {
        var failures = new ZLinkFailureCollector(initializationFailure);
        if (receiveFlowRegistration is not null)
            await failures
                .CaptureAsync(() =>
                    ZLinkReceiveFlowController.DisposeRegistrationAsync(receiveFlowRegistration)
                )
                .ConfigureAwait(false);
        if (composite is not null)
            await failures.CaptureAsync(composite.DisposeAsync).ConfigureAwait(false);
        else if (standalone is not null)
            await failures.CaptureAsync(standalone.DisposeAsync).ConfigureAwait(false);
        failures.ThrowIfAny();
    }
}
