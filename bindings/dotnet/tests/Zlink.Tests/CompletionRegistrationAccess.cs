// SPDX-License-Identifier: MPL-2.0

using static Systems.Zlink.Tests.CompletionOwnerTestAccess;

namespace Systems.Zlink.Tests;

internal static class CompletionRegistrationAccess
{
    internal static object Drain(object owner, IPoller poller) =>
        Invoke(owner, "Drain", Field(poller, "_state"), null)!;

    internal static int Width(object owner) => ((Array)Field(owner, "_buckets")).Length;

    internal static Action CaptureRemoval(object owner, object entry)
    {
        var head = ((Array)Field(owner, "_buckets")).GetValue(1)!;
        return () => Invoke(head, "Remove", owner, entry);
    }
}
