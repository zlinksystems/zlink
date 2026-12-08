namespace Zlink.NetworkSync.Simulation;

/// <summary>The server's validation result for an action's claimed view time.</summary>
public enum NetworkSyncActionValidationStatus
{
    Accepted,
    Rejected,
    Current,
    Clamped
}

public readonly record struct NetworkSyncActionValidation(
    NetworkSyncActionValidationStatus Status,
    long FromTick,
    long ToTick,
    double Fraction);
