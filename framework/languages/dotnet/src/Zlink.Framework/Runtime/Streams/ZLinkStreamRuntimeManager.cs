using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Timers;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkStreamRuntimeManager(
    IServiceProvider services,
    IZLinkBackendAdapterFactory backendAdapterFactory,
    ZLinkFrameworkRegistration registration
) : IAsyncDisposable
{
    private static readonly TimeSpan ReportPeriod = TimeSpan.FromSeconds(1);

    private readonly HashSet<IZLinkBackendStreamSocket> _unattachedSockets = [];
    private Task? _disposeTask;
    private IDisposable? _authenticationAdmissionMetrics;
    private ZLinkTimer? _admissionReportTimer;
    private ZLinkAdmissionQueueNode? _admissionQueue;

    public ValueTask DisposeAsync() =>
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                async () =>
                {
                    var failures = new ZLinkFailureCollector();
                    if (_admissionReportTimer is { } timer)
                        await failures.CaptureAsync(timer.DisposeAsync).ConfigureAwait(false);
                    if (_admissionQueue is { } queue)
                        await failures.CaptureAsync(queue.DisposeAsync).ConfigureAwait(false);
                    foreach (var socket in _unattachedSockets.ToArray())
                        await failures
                            .CaptureAsync(async () =>
                            {
                                socket.LimitLinger(TimeSpan.Zero);
                                await socket.DisposeAsync().ConfigureAwait(false);
                                _unattachedSockets.Remove(socket);
                            })
                            .ConfigureAwait(false);
                    _authenticationAdmissionMetrics?.Dispose();
                    failures.ThrowIfAny();
                }
            )
        );

    /// <summary>
    ///     Creates each STREAM node. The node is recorded in <paramref name="state" /> as soon
    ///     as its socket exists and receives the monitor and endpoints as they are created, so
    ///     the state's startup rollback and shutdown dispose a partly started node the same
    ///     way as a running one. Until the node exists, this method owns the socket and
    ///     disposes it when creating the node fails.
    /// </summary>
    public async ValueTask InitializeStreamNodesAsync(ZLinkFrameworkComponentState state)
    {
        if (registration.StreamNodes.Count == 0)
            return;

        state.StreamRuntimeManager = this;
        var monitoringAdapter = backendAdapterFactory.CreateMonitoringAdapter();

        var authenticationOptions = registration.StreamNodes.Values.First().AuthenticationAdmission;
        var authenticationAdmission = new ZLinkAuthenticationAdmission(authenticationOptions);
        _authenticationAdmissionMetrics =
            Diagnostics.ZLinkRuntimeMetrics.RegisterAuthenticationAdmission(() =>
                authenticationAdmission.InFlight
            );

        ZLinkAdmissionQueueNode? queue = null;
        if (registration.AdmissionQueue is { } config)
        {
            queue = new ZLinkAdmissionQueueNode(
                config,
                state.SpotNodes[
                    ZLinkSpotNodeName.FromBoundary(config.MeshName, nameof(config.MeshName))
                ],
                services.GetRequiredService<ZLinkLocationLifecycle>(),
                services.GetRequiredService<IZLinkSpotClient>(),
                state,
                authenticationAdmission,
                authenticationOptions.Limit
            );
            _admissionQueue = queue;
        }

        // One connect token consumption record per server instance (02-udp-transport.md:87,115):
        // nodes with the same Spot address, key and protocol share it.
        var connectTokenRecords =
            new Dictionary<
                (string Spot, string Key, ulong Protocol),
                ZLinkUdpConnectTokenRegistry
            >();
        foreach (var streamNodeRegistration in registration.StreamNodes.Values)
        {
            ZLinkConnectTokenVerificationRuntime? connectTokenVerification = null;
            if (streamNodeRegistration.ConnectTokenVerification is { Enabled: true } tokens)
            {
                var recordKey = (
                    tokens.SpotAddress!,
                    Convert.ToHexString(tokens.Key!),
                    tokens.ProtocolId!.Value
                );
                if (!connectTokenRecords.TryGetValue(recordKey, out var record))
                {
                    record = new ZLinkUdpConnectTokenRegistry(
                        tokens.SpotAddress!,
                        registration.TimeProvider.GetUtcNow(),
                        registration.TimeProvider
                    );
                    connectTokenRecords.Add(recordKey, record);
                }
                connectTokenVerification = new ZLinkConnectTokenVerificationRuntime(tokens, record);
            }
            var socket = state.Context.CreateStreamSocket(
                streamNodeRegistration.StreamNodeName,
                actorDispatchNode: null
            );
            _unattachedSockets.Add(socket);
            ZLinkStreamNodeRuntime runtime;
            try
            {
                runtime = new ZLinkStreamNodeRuntime(
                    streamNodeRegistration.StreamNodeName,
                    services,
                    socket,
                    monitor: null,
                    streamNodeRegistration.HeaderSessionType,
                    state.TaskRunner,
                    streamNodeRegistration.BindsUdp ? "udp"
                        : streamNodeRegistration.TlsServer is null ? "tcp"
                        : "tls",
                    timeProvider: registration.TimeProvider,
                    actorDispatchEnabled: streamNodeRegistration.ActorDispatchEnabled,
                    maxMessageSize: streamNodeRegistration.SocketConfig.MaxMessageSize,
                    applicationJobQueue: state.ApplicationJobQueue,
                    authenticationAdmission: authenticationAdmission,
                    admissionQueue: queue,
                    connectTokenVerification: connectTokenVerification
                );
            }
            catch (Exception error)
            {
                var failures = new ZLinkFailureCollector(error);
                await failures
                    .CaptureAsync(async () =>
                    {
                        socket.LimitLinger(TimeSpan.Zero);
                        await socket.DisposeAsync().ConfigureAwait(false);
                        _unattachedSockets.Remove(socket);
                    })
                    .ConfigureAwait(false);
                failures.ThrowIfAny();
                throw;
            }
            _unattachedSockets.Remove(socket);
            state.StreamNodes.Add(streamNodeRegistration.StreamNodeName, runtime);

            if (streamNodeRegistration.TlsServer is { } tlsServer)
                socket.SetTlsServer(
                    tlsServer.CertPath,
                    tlsServer.KeyPath,
                    tlsServer.RequireClientCert
                );

            socket.ApplySocketConfig(streamNodeRegistration.SocketConfig);
            // Core does not replay monitor events, so the monitor is open before the first address:
            // a connection made the moment the address opens still reports ConnectionReady.
            runtime.AttachMonitor(monitoringAdapter.OpenSocketMonitor(socket));
            var boundEndpoint = BindEndpoints(
                socket,
                streamNodeRegistration,
                registration.NetworkOptions
            );
            runtime.SetEndpoints(
                boundEndpoint,
                ZLinkNetworkEndpointResolver.Advertise(
                    boundEndpoint,
                    streamNodeRegistration.AdvertiseHost,
                    streamNodeRegistration.BindHost,
                    registration.NetworkOptions
                )
            );
            // Prepare the receive poller during startup so backend creation failures fail
            // StartAsync before the host publishes Serving or enters Running.
            runtime.PrepareReceivePoller();
            // Host relocation §3 and location runtime §5: keep receive and monitor loops stopped
            // while Preparing. ZLinkFrameworkRuntime starts them once Running and owner admission
            // is open; Core retains monitor and packet events queued after bind.
            await state
                .ListenerRecords.RecordAsync(
                    ZLinkListenerKind.Stream,
                    streamNodeRegistration.StreamNodeName,
                    runtime.AdvertisedEndpoint!
                )
                .ConfigureAwait(false);
        }
        if (queue is not null)
            _admissionReportTimer = new ZLinkTimer(
                "admission-queue-report",
                ReportPeriod,
                new ZLinkTimerOptions(),
                state.StopTokenSource.Token,
                queue.ReportAsync,
                (_, error, _, _) =>
                {
                    state.ErrorSink.ReportRuntimeTaskException("admission-queue-report", error);
                    return ValueTask.CompletedTask;
                },
                scheduler: state.TimerScheduler
            );
    }

    internal static string BindEndpoints(
        IZLinkBackendStreamSocket socket,
        ZLinkStreamNodeRegistration streamNode,
        ZLinkNetworkOptionsModel networkOptions
    )
    {
        var bindEndpoint =
            streamNode.BindEndpoint
            ?? ZLinkNetworkEndpointResolver.Bind(
                explicitEndpoint: null,
                streamNode.ListenPort,
                streamNode.BindHost,
                networkOptions
            );
        if (streamNode.BindsUdp)
            socket.ConfigureUdp(streamNode.ConnectTokenVerification);
        socket.Bind(bindEndpoint);

        var boundEndpoint = socket.GetLastEndpoint();
        if (string.IsNullOrWhiteSpace(boundEndpoint))
        {
            if (streamNode.ListenPort == 0)
                throw new ZLinkConfigurationException(
                    $"STREAM node '{streamNode.StreamNodeName}' did not report the endpoint selected for port 0."
                );
            boundEndpoint = bindEndpoint;
        }

        if (streamNode.FallbackEndpoint is { } fallback)
            socket.Bind(fallback);
        return boundEndpoint;
    }
}
