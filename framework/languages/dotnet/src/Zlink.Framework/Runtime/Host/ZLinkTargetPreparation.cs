using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.Runtime.Host;

// One claim covers the whole inventory, from admission through rollback or publication.
internal sealed class ZLinkTargetPreparation(
    ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
    ZLinkAuthorityKey[] keys
)
{
    private readonly TaskCompletionSource _prepared = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly TaskCompletionSource<bool> _released = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private Func<Task>? _observe;
    private Task? _terminal;
    private Func<bool>? _hidden;

    internal ZLinkServiceWireCodec.RelocationPrepareRecord Prepare => prepare;
    internal ZLinkAuthorityKey[] Keys => keys;

    internal Task Prepared => _prepared.Task;
    internal bool HasStage => Prepared.IsCompleted && _terminal is { IsCompleted: false };
    internal bool Released { get; set; }
    internal ZLinkTargetPreparation? Replaces { get; set; }

    internal bool IsReplacementFor(ZLinkTargetPreparation previous)
    {
        var before = previous.Prepare;
        if (prepare.RelocationId != before.RelocationId)
            return false;
        if (
            prepare.Coordinator != before.Coordinator
            || prepare.Target != before.Target
            || prepare.Object != before.Object
            || before.TargetAttemptGeneration == ulong.MaxValue
            || prepare.TargetAttemptGeneration != before.TargetAttemptGeneration + 1
            || keys.Length != previous.Keys.Length
            || !keys.ToHashSet().SetEquals(previous.Keys)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.AlreadyExists,
                "Relocation target attempt does not follow the prepared identity."
            );
        return true;
    }

    internal void Attach(Task terminal, Func<Task> observe, Func<bool> hidden)
    {
        _terminal = terminal;
        _observe = observe;
        _hidden = hidden;
    }

    internal async Task FinishAsync(Action release)
    {
        _prepared.TrySetResult();
        if (_terminal is not null)
            await _terminal.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        var hidden = _terminal?.IsFaulted == true || _hidden?.Invoke() == true;
        if (!hidden)
            release();
        _released.TrySetResult(!hidden);
    }

    internal async Task WaitAsync(ZLinkTargetPreparation next, CancellationToken token)
    {
        await _prepared.Task.WaitAsync(token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        if (_terminal is { IsCompleted: false })
            await _observe!().WaitAsync(token).ConfigureAwait(false);
        if (!await _released.Task.WaitAsync(token).ConfigureAwait(false))
        {
            var key = keys.First(next.Keys.Contains);
            var message =
                $"Relocation staging retained {key.Value} after {prepare.RelocationId}/{prepare.TargetAttemptGeneration} before {next.Prepare.RelocationId}/{next.Prepare.TargetAttemptGeneration}.";
            ZLinkFrameworkDebugLog.SpotDiscovery($"{message}");
            throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, message);
        }
    }
}
