namespace Zlink.NetworkSync.Server;

/// <summary>The contract a game implements for a match (11 spec section 2).</summary>
public interface INetworkSyncGame<TInput, TAction, TObject>
{
    void Step(in NetworkSyncStep<TInput, TAction> step);

    void CaptureObjects(NetworkSyncObjectWriter<TObject> writer);

    TInput MissingInput(string actorId) => default!;
}

/// <summary>Optional per-tick state for action rewind queries (07 spec).</summary>
public interface INetworkSyncRewindable<TRewind>
{
    TRewind CaptureRewind();
}

/// <summary>Optional per-recipient object visibility and weights (13 spec).</summary>
public interface INetworkSyncInterest<TObject>
{
    void Select(string actorId, NetworkSyncObjectView<TObject> objects, NetworkSyncInterestWriter interest);
}
