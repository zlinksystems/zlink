namespace ZLink.Framework.Perf;

public static class ServerDrivenStreams
{
    public static async Task AwaitAdmissionAsync(ValueTask admitted, Task completion)
    {
        try
        {
            await admitted.ConfigureAwait(false);
        }
        catch
        {
            await completion.ConfigureAwait(false);
        }
    }

    public static async Task RunRequestsAsync(
        Measurement measurement,
        int streamCount,
        Func<int, Task> operation
    )
    {
        var stream = 0;
        while (measurement.CanIssue)
        {
            await operation(stream).ConfigureAwait(false);
            if (++stream == streamCount)
            {
                stream = 0;
                await Task.Yield();
            }
        }
    }

    public static Task RunRequestsAsync(
        Measurement measurement,
        int streamCount,
        Func<int, (ValueTask Admitted, Task Completed)> operation
    ) =>
        measurement.Config is { scenario: "stream-clientserver-comparison", mode: "request" }
            ? RunTerminalStreamsAsync(measurement, streamCount, stream => operation(stream).Completed)
            : RunRequestsAsync(measurement, streamCount, stream =>
            {
                var (admitted, completed) = operation(stream);
                return AwaitAdmissionAsync(admitted, completed);
            });

    public static Task RunTerminalStreamsAsync(
        Measurement measurement,
        int streamCount,
        Func<int, Task> operation
    ) =>
        Task.WhenAll(
            Enumerable
                .Range(0, streamCount)
                .Select(stream => RunTerminalStreamAsync(measurement, operation, stream))
        );

    private static async Task RunTerminalStreamAsync(
        Measurement measurement,
        Func<int, Task> operation,
        int stream
    )
    {
        while (measurement.CanIssue)
            await operation(stream).ConfigureAwait(false);
    }
}
