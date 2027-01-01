using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.Runtime.Backend.DotNet.Adapters;

/// <summary>
/// Owns one binding context and the Framework backend-resource creation policy.
/// The binding context never crosses this port into semantic runtime code.
/// </summary>
internal sealed class ZLinkDotNetBackendRuntimeContext : IZLinkBackendRuntimeContext
{
    private readonly IContext _context;
    private readonly ILogger<ZLinkManagedMeshNode>? _meshNodeLogger;
    private readonly ZLinkTelemetrySubmission? _telemetrySubmission;
    private readonly ZLinkDrainAdmissionGate? _drainAdmission;
    private readonly TimeProvider? _deadlineTimeProvider;
    private ZLinkApplicationJobQueue? _applicationJobQueue;
    private Task? _disposeTask;

    public ZLinkDotNetBackendRuntimeContext(
        ILogger<ZLinkManagedMeshNode>? meshNodeLogger = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null,
        ZLinkDrainAdmissionGate? drainAdmission = null,
        TimeProvider? deadlineTimeProvider = null
    )
        : this(
            Systems.Zlink.Zlink.CreateContext(),
            meshNodeLogger,
            telemetrySubmission,
            drainAdmission,
            deadlineTimeProvider
        ) { }

    internal ZLinkDotNetBackendRuntimeContext(
        IContext context,
        ILogger<ZLinkManagedMeshNode>? meshNodeLogger = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null,
        ZLinkDrainAdmissionGate? drainAdmission = null,
        TimeProvider? deadlineTimeProvider = null
    )
    {
        _meshNodeLogger = meshNodeLogger;
        _telemetrySubmission = telemetrySubmission;
        _drainAdmission = drainAdmission;
        _deadlineTimeProvider = deadlineTimeProvider;
        _context = context;
        try
        {
            _context.Options.Blocky = false;
        }
        catch
        {
            _context.Dispose();
            throw;
        }
    }

    public void ConfigureCoreHwm(AutoHwmProfile profile, ulong memoryLimitBytes, ulong budgetBytes)
    {
        ThrowIfDisposed();
        _context.Options.CoreHwmProfile = profile;
        _context.Options.CoreHwmMemoryLimitBytes = memoryLimitBytes;
        _context.Options.CoreHwmBudgetBytes = budgetBytes;
        _context.Options.AutoHwmEnabled = true;
        _context.RecalculateAutoHwm();
    }

    public CoreHwmBudgetSnapshot GetCoreHwmBudgetSnapshot()
    {
        ThrowIfDisposed();
        return _context.GetCoreHwmBudgetSnapshot();
    }

    public void ResetCoreHwmBudgetMetrics()
    {
        ThrowIfDisposed();
        _context.ResetCoreHwmBudgetMetrics();
    }

    public void ConfigureApplicationJobQueue(ZLinkApplicationJobQueue applicationJobQueue)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(applicationJobQueue);
        if (
            Interlocked.CompareExchange(ref _applicationJobQueue, applicationJobQueue, null)
            is not null
        )
            throw new InvalidOperationException("The Application Job Queue is already configured.");
    }

    public IDealerSocket CreateDealerSocket()
    {
        ThrowIfDisposed();
        return _context.CreateDealerSocket();
    }

    public IRouterSocket CreateRouterSocket()
    {
        ThrowIfDisposed();
        return _context.CreateRouterSocket();
    }

    public IPubSocket CreatePublisherSocket()
    {
        ThrowIfDisposed();
        return _context.CreatePubSocket();
    }

    public ISubSocket CreateSubscriberSocket()
    {
        ThrowIfDisposed();
        return _context.CreateSubSocket();
    }

    public IZLinkBackendSpotNode CreateSpotNode(string meshName)
    {
        ThrowIfDisposed();
        return new ZLinkBackendSpotNodeWrapper(
            new ZLinkManagedMeshNode(
                _context,
                meshName,
                applicationJobQueue: _applicationJobQueue,
                logger: _meshNodeLogger,
                telemetrySubmission: _telemetrySubmission,
                getOutboundDrainingToken: _drainAdmission is null
                    ? null
                    : () => _drainAdmission.OutboundDrainingToken,
                drainAdmission: _drainAdmission,
                deadlineTimeProvider: _deadlineTimeProvider
            ),
            _applicationJobQueue
        );
    }

    public IZLinkBackendStreamSocket CreateStreamSocket(
        string standaloneMeshName,
        IZLinkBackendSpotNode? actorDispatchNode = null
    )
    {
        ThrowIfDisposed();
        var socket = _context.CreateStreamSocket();
        socket.Options.Linger = ZLinkSocketConfig.DefaultStreamLinger;

        // Actor-dispatch STREAM nodes reuse the Framework's single MeshNode.
        // Only a stream without a shared node creates and owns its standalone
        // node; the ownership decision remains at this integration boundary.
        if (actorDispatchNode is ZLinkBackendSpotNodeWrapper shared)
            return new ZLinkBackendStreamSocketWrapper(
                socket,
                shared.NativeNode,
                shared.Completions,
                ownsNode: false
            );

        var node = new ZLinkManagedMeshNode(
            _context,
            standaloneMeshName,
            applicationJobQueue: _applicationJobQueue,
            logger: _meshNodeLogger,
            telemetrySubmission: _telemetrySubmission,
            deadlineTimeProvider: _deadlineTimeProvider
        );
        var completions = new ZLinkMeshCompletionTable();
        var completionPump = new ZLinkMeshDispatchPump(node, completions, _applicationJobQueue);
        node.SetRoutingId(RoutingId.From(Guid.NewGuid()));
        node.SetBind($"inproc://zlink-stream-{Guid.NewGuid():N}");
        node.Start();
        completionPump.EnsureStarted();
        return new ZLinkBackendStreamSocketWrapper(
            socket,
            node,
            completions,
            ownsNode: true,
            ownedCompletionPump: completionPump
        );
    }

    public void Shutdown() => _context.Shutdown();

    public ValueTask DisposeAsync() =>
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () => _context.DisposeAsync().AsTask()
            )
        );

    private void ThrowIfDisposed()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeTask) is not null, this);
    }
}

internal sealed class ZLinkDotNetMonitoringBackendAdapter : IZLinkMonitoringBackendAdapter
{
    private const ulong StreamListenerMonitorQueueBudgetBytes = 128UL * 1024UL * 1024UL;

    public IZLinkBackendSocketMonitor OpenSocketMonitor(IAsyncDisposable socket)
    {
        var nativeMonitor = socket switch
        {
            IDealerSocket dealer => dealer.MonitorOpen(),
            IRouterSocket router => router.MonitorOpen(),
            IPubSocket publisher => publisher.MonitorOpen(),
            ISubSocket subscriber => subscriber.MonitorOpen(),
            ZLinkBackendStreamSocketWrapper stream => stream.NativeSocket.MonitorOpen(
                SocketEvent.All,
                StreamListenerMonitorQueueBudgetBytes
            ),
            _ => throw new InvalidOperationException("Expected a supported .NET binding socket."),
        };
        return new ZLinkBackendSocketMonitorWrapper(nativeMonitor);
    }
}
