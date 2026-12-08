namespace Zlink.NetworkSync.Server;

/// <summary>The contract a game implements for a match (11 spec section 2).</summary>
public interface INetworkSyncGame<TInput, TAction, TState>
{
    /// <summary>Runs one tick. Synchronous; <paramref name="step"/> is valid only during the call.</summary>
    void Step(in NetworkSyncStep<TInput, TAction> step);

    /// <summary>Returns an immutable full state when a snapshot is due. The value goes to every recipient.</summary>
    TState Capture();

    /// <summary>The input used when a player has none and there is no input to hold. Defaults to <c>default</c>.</summary>
    TInput MissingInput(string actorId) => default!;
}

/// <summary>Optional: the game records state per tick for action rewind queries (07 spec).</summary>
public interface INetworkSyncRewindable<TRewind>
{
    TRewind CaptureRewind();
}

/// <summary>Optional: per-recipient state (13 spec). When implemented the server does not call <c>Capture()</c>.</summary>
public interface INetworkSyncInterest<TState>
{
    TState CaptureFor(string recipientActorId);
}

/// <summary>Optional: the server sends deltas against a recipient's acknowledged baseline (12 spec).</summary>
public interface INetworkSyncDeltaEncoder<TState, TDelta>
{
    TDelta Diff(TState previous, TState current);
}
