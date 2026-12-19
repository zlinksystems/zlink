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
    )
    {
        return measurement.Config switch
        {
            { scenario: "stream-clientserver-comparison", mode: "request" } =>
                RunComparisonStreams(yieldWhenCompleted: true),
            { scenario: "stream-clientserver-comparison", mode: "send" } =>
                RunComparisonStreams(yieldWhenCompleted: false),
            _ => RunRequestsAsync(measurement, streamCount, Admit),
        };

        Task RunComparisonStreams(bool yieldWhenCompleted) =>
            Task.WhenAll(
                Enumerable
                    .Range(0, streamCount)
                    .Select(stream =>
                        Task.Run(() =>
                            RunTerminalStreamAsync(measurement, Admit, stream, yieldWhenCompleted)
                        )
                    )
            );

        Task Admit(int stream)
        {
            var (admitted, completed) = operation(stream);
            return AwaitAdmissionAsync(admitted, completed);
        }
    }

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
        int stream,
        bool yieldWhenCompleted = false
    )
    {
        while (measurement.CanIssue)
        {
            var pending = operation(stream);
            var completedSynchronously = yieldWhenCompleted && pending.IsCompleted;
            await pending.ConfigureAwait(false);
            // Release the worker thread when admission finishes inline so completions and other streams run.
            if (completedSynchronously)
                await Task.Yield();
        }
    }
}
