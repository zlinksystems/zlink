using System.Diagnostics;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

internal static class StopDeadlineExpiry
{
    // Host relocation flow §14: a Store call still pending at the stop deadline is handed to its
    // lifetime owner and the stop ends as TeardownFailed. A test that expects DeadlineExceeded
    // expires the deadline here, at an instant with no pending Store call.
    internal static async Task ExpireWhenStoreIsIdleAsync(
        ZLinkLocationRegistration registration,
        Func<Task> expireStopDeadline
    )
    {
        var watch = Stopwatch.StartNew();
        while (watch.Elapsed < TestTimeouts.Hang)
        {
            // The idle check and the expiry are one step under every lifetime gate: a Store
            // call submitted meanwhile waits and is refused after the expiry.
            var expired = registration.RunIfStoreIdle(expireStopDeadline);
            if (expired is not null)
            {
                await expired.WaitAsync(TestTimeouts.Hang);
                return;
            }
            await Task.Delay(1);
        }
        throw new TimeoutException("The Store calls did not become idle before the expiry.");
    }
}
