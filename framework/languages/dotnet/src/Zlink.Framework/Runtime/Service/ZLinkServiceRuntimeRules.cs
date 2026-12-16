using Zlink.Framework.Runtime.Protocol.ServiceWire;

namespace Zlink.Framework.Runtime.Service;

internal static class ZLinkServiceRuntimeRules
{
    internal const uint MaximumCompleteMessageBytes = ServiceWireValidator.BOUNDS.uint32Max;

    internal static readonly TimeSpan ActorBindingReplacementCloseDelay = TimeSpan.FromMilliseconds(
        ServiceWireValidator.CONSTANTS.ActorBindingReplacementCloseDelayMs
    );

    internal static readonly TimeSpan ActorCreationTerminalRetention = TimeSpan.FromMilliseconds(
        ServiceWireValidator.CONSTANTS.ActorCreationTerminalRetentionMs
    );

    internal static readonly TimeSpan OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(
        ServiceWireValidator.CONSTANTS.OwnerLeaseRenewIntervalMs
    );

    internal static readonly TimeSpan OwnerLeaseTtl = TimeSpan.FromMilliseconds(
        ServiceWireValidator.CONSTANTS.OwnerLeaseTtlMs
    );

    internal static readonly TimeSpan OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(
        ServiceWireValidator.CONSTANTS.OwnerLeaseRenewTimeoutMs
    );

    internal static readonly TimeSpan OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(
        ServiceWireValidator.CONSTANTS.OwnerLeaseFencingMarginMs
    );

    internal static readonly string FrameworkJsonContentType = ServiceWireValidator
        .CONSTANTS
        .FrameworkJsonContentType;
}
