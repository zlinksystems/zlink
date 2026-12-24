using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// A destroy returns once its Closing CAS succeeds (Actor model §6.8). A test that needs the
/// state after the remaining steps waits for their end here, and receives their failure.
/// </summary>
internal static class ActorDestroyTerminal
{
    internal static async Task WaitAsync(ZLinkActorRuntimeState state)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        // No incarnation has this generation, so every running destroy is a prior one.
        await state.WaitForPriorDestroyAsync(ulong.MaxValue, deadline.Token);
    }

    /// <summary>The registry keeps the Actor until its destroy ends.</summary>
    internal static Task WaitAsync(ZLinkFrameworkRuntime runtime, string actorId) =>
        runtime.TryGetActorState(actorId, out var state) ? WaitAsync(state) : Task.CompletedTask;
}
