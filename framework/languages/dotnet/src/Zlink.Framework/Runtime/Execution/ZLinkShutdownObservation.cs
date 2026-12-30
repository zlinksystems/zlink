namespace Zlink.Framework.Runtime.Execution;

internal static class ZLinkShutdownObservation
{
    internal static ITimer Start(
        TimeProvider clock,
        Action<List<string>> collect,
        Action<string> report
    )
    {
        var interval = TimeSpan.FromSeconds(30);
        void Observe(object? state)
        {
            try
            {
                var items = new List<string>();
                collect(items);
                if (items.Count != 0)
                    report(string.Join(", ", items));
            }
            catch (Exception)
            {
                // A retired owner or a failing diagnostic sink cannot decide shutdown.
            }
        }

        var timer = clock.CreateTimer(Observe, null, interval, interval);
        Observe(null);
        return timer;
    }
}
