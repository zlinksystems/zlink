using Zlink.Framework.Runtime.Protocol.ServiceWire;

namespace Zlink.Framework.Runtime.Service;

internal static class ZLinkServiceRuntimeRules
{
    internal static readonly uint MaximumCompleteMessageBytes = checked((uint)ReadNumber(
        "complete-message-bound-integrity", 2
    ));

    internal static readonly TimeSpan ActorBindingReplacementCloseDelay = TimeSpan.FromMilliseconds(
        ReadNumber("callback-terminal-then-fixed-100ms-delay-then-framework-close", 2)
    );

    internal static readonly TimeSpan ActorCreationTerminalRetention = TimeSpan.FromMilliseconds(
        ReadNumber("actor-create-terminal-operation-integrity", 3)
    );

    private const string OwnerLeaseTimingRule = "owner-lease-timing-integrity";

    internal static readonly TimeSpan OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(
        ReadNumber(OwnerLeaseTimingRule, 1)
    );

    internal static readonly TimeSpan OwnerLeaseTtl = TimeSpan.FromMilliseconds(
        ReadNumber(OwnerLeaseTimingRule, 2)
    );

    internal static readonly TimeSpan OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(
        ReadNumber(OwnerLeaseTimingRule, 3)
    );

    internal static readonly TimeSpan OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(
        ReadNumber(OwnerLeaseTimingRule, 4)
    );

    internal static readonly string FrameworkJsonContentType =
        ReadValue("framework-json-v1-integrity", 1).Text!;

    private static long ReadNumber(string name, int index) => ReadValue(name, index).Number!.Value;

    private static RuntimeRuleValue ReadValue(string name, int index)
    {
        foreach (var rule in ServiceWireValidator.RUNTIME_RULES)
        {
            if (StringComparer.Ordinal.Equals(rule.Name, name))
                return rule.Tuple[index];
        }
        throw new InvalidOperationException($"The generated service wire rule '{name}' is missing.");
    }
}
