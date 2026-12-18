// SPDX-License-Identifier: MPL-2.0

using static Systems.Zlink.Tests.CompletionOwnerTestAccess;

namespace Systems.Zlink.Tests;

internal static class CompletionRegistrationAccess
{
    internal static object Drain(object owner, IPoller poller) =>
        Invoke(owner, "Drain", Field(poller, "_state"), null)!;
}
