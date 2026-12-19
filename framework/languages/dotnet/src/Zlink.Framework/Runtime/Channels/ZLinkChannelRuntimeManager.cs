using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkChannelRuntimeManager(
    IZLinkBackendAdapterFactory backendAdapterFactory,
    ZLinkFrameworkRegistration registration,
    ZLinkChannelReceiveLoop receiveLoop,
    ZLinkFanoutRuntimeService fanoutRuntime,
    Func<ZLinkMessageFlowTracer>? outboundFlow = null,
    ILoggerFactory? loggerFactory = null,
    ZLinkDispatchErrorReporter? dispatchErrors = null
)
{
    private readonly ZLinkChannelBundleFactory _bundleFactory = new(registration);

    public ZLinkChannelRuntimeBundle GetPublisherBundle(
        ZLinkFrameworkComponentState state,
        string channelName
    )
    {
        return state
            .RunStateAsync(() =>
            {
                if (state.PublisherBundles.TryGetValue(channelName, out var existing))
                    return existing;
                if (
                    !registration.Channels.TryGetValue(channelName, out var channel)
                    || channel.Publisher is null
                )
                    throw new ZLinkConfigurationException(
                        $"Channel publisher '{channelName}' is not registered."
                    );

                throw new ZLinkConfigurationException(
                    $"Channel publisher '{channelName}' is not initialized."
                );
            })
            .GetAwaiter()
            .GetResult();
    }

    public ZLinkClientServerClientRuntime GetClientServerClientRuntime(
        ZLinkFrameworkComponentState state,
        string channelName
    )
    {
        return state
            .RunStateAsync(
                static lookup =>
                {
                    if (
                        lookup.State.ClientServerClientRuntimes.TryGetValue(
                            lookup.ChannelName,
                            out var runtime
                        )
                    )
                        return runtime;
                    throw new ZLinkConfigurationException(
                        $"ClientServer client channel '{lookup.ChannelName}' is not initialized."
                    );
                },
                (State: state, ChannelName: channelName)
            )
            .GetAwaiter()
            .GetResult();
    }

    public async ValueTask InitializeInboundChannelsAsync(ZLinkFrameworkComponentState state)
    {
        foreach (var entry in registration.Channels)
        {
            var channelName = entry.Key;
            var channel = entry.Value;

            if (channel.HasClientServerServer)
            {
                var bundle = await _bundleFactory
                    .CreateClientServerServerBundleAsync(state, channelName, channel)
                    .ConfigureAwait(false);
                var advertisedEndpoint = (
                    bundle.ClientServerServer
                    ?? throw new InvalidOperationException(
                        "ClientServer server identity is not initialized."
                    )
                ).AdvertisedEndpoint;
                AwaitStateLane(
                    state.RunStateAsync(() =>
                    {
                        state.ClientServerServerBundles.Add(channelName, bundle);
                        // The runner starts its callback after registration. Suppress
                        // the state-lane AsyncLocal at task construction so its
                        // synchronous callback prefix is an independent caller.
                        using (ExecutionContext.SuppressFlow())
                            bundle.StartReceiveLoop(
                                state.TaskRunner,
                                $"client-server:{channelName}",
                                ct =>
                                    receiveLoop.RunClientServerLoop(
                                        channelName,
                                        (IRouterSocket)bundle.Socket,
                                        bundle.ClientServerServer
                                            ?? throw new InvalidOperationException(
                                                "ClientServer server identity is not initialized."
                                            ),
                                        state.ApplicationJobQueue,
                                        state.ErrorSink,
                                        ct,
                                        state.ForceStopTokenSource.Token
                                    )
                            );
                    })
                );
                await state
                    .ListenerRecords.RecordAsync(
                        ZLinkListenerKind.ClientServer,
                        channelName,
                        advertisedEndpoint
                    )
                    .ConfigureAwait(false);
            }

            if (channel.Subscriber is not null)
            {
                if (channel.Subscriber.AcquisitionMode == ZLinkPeerAcquisitionMode.AutoConnect)
                {
                    AwaitStateLane(
                        state.RunStateAsync(() =>
                            state.AutomaticFanoutSubscriberRuntimes.Add(
                                channelName,
                                new ZLinkAutomaticFanoutSubscriberRuntime(
                                    channelName,
                                    state.Context,
                                    channel.Subscriber.SocketConfig,
                                    channel.Subscriber.Topics,
                                    receiveLoop,
                                    fanoutRuntime,
                                    state.ErrorSink,
                                    state.TaskRunner,
                                    state.StopTokenSource.Token,
                                    state.ForceStopTokenSource.Token,
                                    applicationJobQueue: state.ApplicationJobQueue
                                )
                            )
                        )
                    );
                    continue;
                }

                var bundle = await _bundleFactory
                    .CreateSubscriberBundleAsync(state, channelName, channel)
                    .ConfigureAwait(false);
                AwaitStateLane(
                    state.RunStateAsync(() =>
                    {
                        state.SubscriberBundles.Add(channelName, bundle);
                        using (ExecutionContext.SuppressFlow())
                            bundle.StartReceiveLoop(
                                state.TaskRunner,
                                $"channel-subscriber:{channelName}",
                                ct =>
                                    receiveLoop.RunSubscriberLoop(
                                        channelName,
                                        (ISubSocket)bundle.Socket,
                                        state.ApplicationJobQueue,
                                        state.ErrorSink,
                                        ct,
                                        state.ForceStopTokenSource.Token
                                    )
                            );
                    })
                );
            }
        }
    }

    public async ValueTask InitializePublisherChannelsAsync(ZLinkFrameworkComponentState state)
    {
        foreach (var entry in registration.Channels)
        {
            if (entry.Value.HasClientServerClient)
            {
                var channel = entry.Value;
                var runtime = new ZLinkClientServerClientRuntime(
                    entry.Key,
                    state.Context,
                    channel.Client!.SocketConfig,
                    state.StopTokenSource.Token,
                    state.ErrorSink,
                    state.TaskRunner,
                    outboundFlow?.Invoke(),
                    registration.TimeProvider,
                    loggerFactory?.CreateLogger<ZLinkClientServerClientRuntime>(),
                    dispatchErrors
                );
                // Always register same-process server info so loopback manual endpoint merge
                // works with or without Location Store; connectByDefault is true only without Store.
                var localServer = AwaitStateLane(
                    state.RunStateAsync(() =>
                    {
                        state.ClientServerClientRuntimes.Add(entry.Key, runtime);
                        return
                            channel.HasClientServerServer
                            && state.ClientServerServerBundles.TryGetValue(
                                entry.Key,
                                out var server
                            )
                            ? server.ClientServerServer
                                ?? throw new InvalidOperationException(
                                    "ClientServer server identity is not initialized."
                                )
                            : null;
                    })
                );
                if (localServer is not null)
                    await runtime
                        .SetLocalServerAsync(
                            localServer,
                            connectByDefault: !registration.Locations.Enabled
                        )
                        .ConfigureAwait(false);
                runtime.OwnManualConnectionAttachment(
                    channel.Client.ManualConnections.Attach(runtime.AddManual, runtime.RemoveManual)
                );
            }

            if (entry.Value.Publisher is null)
                continue;

            var publisherBundle = await _bundleFactory
                .CreatePublisherBundleAsync(state, entry.Key, entry.Value)
                .ConfigureAwait(false);
            AwaitStateLane(
                state.RunStateAsync(() =>
                {
                    state.PublisherBundles.Add(entry.Key, publisherBundle);
                    using (ExecutionContext.SuppressFlow())
                        state.TaskRunner.RunDetached(
                            $"fanout-beacon:{entry.Key}",
                            cancellationToken =>
                                RunFanoutBeaconLoopAsync(
                                    (IPubSocket)publisherBundle.Socket,
                                    cancellationToken
                                )
                        );
                })
            );
            await state
                .ListenerRecords.RecordAsync(
                    ZLinkListenerKind.Fanout,
                    entry.Key,
                    publisherBundle.FanoutPublisher?.Endpoint
                        ?? throw new InvalidOperationException(
                            "Fanout publisher identity is not initialized."
                        )
                )
                .ConfigureAwait(false);
        }
    }

    private static async ValueTask RunFanoutBeaconLoopAsync(
        IPubSocket publisher,
        CancellationToken cancellationToken
    )
    {
        using var timer = new PeriodicTimer(ZLinkFanoutLivenessProtocol.BeaconInterval);
        while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
        {
            using var payload = Message.From(ZLinkFanoutLivenessProtocol.Payload);
            _ = publisher
                .TryPublish(ZLinkFanoutLivenessProtocol.Topic)
                .Message(payload)
                .Flags(SendFlags.DontWait)
                .Submit();
        }
    }

    public IAsyncDisposable GetMonitoringSocket(
        ZLinkFrameworkComponentState state,
        string sourceName
    )
    {
        var (channelName, capability) = ParseChannelCapabilitySource(sourceName);

        return capability switch
        {
            "subscriber" => AwaitStateLane(
                state.RunStateAsync(() =>
                    state.SubscriberBundles.TryGetValue(channelName, out var subscriberBundle)
                        ? subscriberBundle.Socket
                        : throw new InvalidOperationException(
                            $"Socket monitoring source '{sourceName}' is not registered."
                        )
                )
            ),
            "publisher" => GetPublisherBundle(state, channelName).Socket,
            "client" => GetClientServerClientRuntime(state, channelName).GetMonitoringSocket(),
            "server" => AwaitStateLane(
                state.RunStateAsync(() =>
                    state.ClientServerServerBundles.TryGetValue(channelName, out var serverBundle)
                        ? serverBundle.Socket
                        : throw new InvalidOperationException(
                            $"Socket monitoring source '{sourceName}' is not registered."
                        )
                )
            ),
            _ => throw new InvalidOperationException(
                $"Socket monitoring source '{sourceName}' is not registered."
            ),
        };
    }

    private static (string ChannelName, string Capability) ParseChannelCapabilitySource(
        string sourceName
    )
    {
        ArgumentException.ThrowIfNullOrEmpty(sourceName);

        var separatorIndex = sourceName.LastIndexOf('.');
        if (separatorIndex <= 0 || separatorIndex == sourceName.Length - 1)
            throw new InvalidOperationException(
                $"Socket monitoring source '{sourceName}' must use '<channel>.<capability>'."
            );

        return (sourceName[..separatorIndex], sourceName[(separatorIndex + 1)..]);
    }
}
