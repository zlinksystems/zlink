using Microsoft.Extensions.Logging;

namespace Zlink.Framework.UnitTests;

/// <summary>
/// Keeps the dispatch error records, the message flow records and the stalled connection logs.
/// </summary>
internal sealed class ClientServerReplyRecordLog : ILogger, ILoggerProvider
{
    private const string StalledEvent = "zlink.runtime.client_server.reply_wait_stalled";
    private readonly object _gate = new();
    private readonly List<string> _errors = [];
    private readonly List<string> _flows = [];
    private readonly List<(LogLevel Level, string Text)> _stalled = [];
    internal bool StalledThrows;

    internal IReadOnlyList<string> Errors
    {
        get
        {
            MessageFlowDeliveryTests.WaitForDelivery();
            lock (_gate)
                return [.. _errors];
        }
    }

    internal IReadOnlyList<string> Flows
    {
        get
        {
            MessageFlowDeliveryTests.WaitForDelivery();
            lock (_gate)
                return [.. _flows];
        }
    }

    internal IReadOnlyList<(LogLevel Level, string Text)> Stalled
    {
        get
        {
            lock (_gate)
                return [.. _stalled];
        }
    }

    public ILogger CreateLogger(string categoryName) => this;

    public void Dispose() { }

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter
    )
    {
        if (eventId.Name == StalledEvent)
        {
            if (StalledThrows)
                throw new InvalidOperationException("log");
            lock (_gate)
                _stalled.Add((logLevel, formatter(state, exception)));
            return;
        }
        if (state is not IEnumerable<KeyValuePair<string, object?>> fields)
            return;
        string? reason = null;
        string? action = null;
        string? correlationId = null;
        string? phase = null;
        var dispatchError = false;
        var flow = false;
        foreach (var (key, value) in fields)
        {
            dispatchError |= value is "zlink.dispatch_error";
            flow |= value is "zlink.message_flow";
            if (key == "phase")
                phase = value?.ToString();
            else if (key == "reason")
                reason = value?.ToString();
            else if (key == "action")
                action = value?.ToString();
            else if (key == "corr")
                correlationId = value?.ToString();
        }
        lock (_gate)
        {
            if (dispatchError)
                _errors.Add($"{reason}/{action}:{correlationId}");
            else if (flow)
                _flows.Add($"{phase}:{correlationId}");
        }
    }
}
