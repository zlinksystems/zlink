using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Backend.DotNet.Adapters;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.Runtime.Backend.DotNet;

internal sealed class ZLinkDotNetBackendAdapterFactory(
    ILoggerFactory? loggerFactory = null,
    ZLinkTelemetrySubmission? telemetrySubmission = null,
    ZLinkDrainAdmissionGate? drainAdmission = null,
    Func<TimeProvider>? getTimeProvider = null
) : IZLinkBackendAdapterFactory
{
    private static readonly IZLinkMonitoringBackendAdapter MonitoringAdapter =
        new ZLinkDotNetMonitoringBackendAdapter();

    public IZLinkBackendRuntimeContext CreateRuntimeContext() =>
        new ZLinkDotNetBackendRuntimeContext(
            loggerFactory?.CreateLogger<ZLinkManagedMeshNode>(),
            telemetrySubmission,
            drainAdmission,
            getTimeProvider?.Invoke()
        );

    public IZLinkMonitoringBackendAdapter CreateMonitoringAdapter()
    {
        return MonitoringAdapter;
    }
}
