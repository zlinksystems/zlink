namespace Zlink.Framework.Runtime.Diagnostics;

/// <summary>Temporary reproduction hook. Never part of a fix.</summary>
internal static class DrepHook
{
    internal static Func<string, ValueTask>? Current;

    internal static ValueTask At(string site) => Current?.Invoke(site) ?? ValueTask.CompletedTask;
}
