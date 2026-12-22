using System.Collections.Concurrent;

namespace Zlink.Framework.Runtime.Channels;

// A Received instance owns native message parts until it is returned. The pool
// is used only by ZLinkChannelReceiveLoop.RunClientServerLoop where no consumer
// retains the storage after dispatch or rejection completes. Because every Rent()
// is gated by a host-shared permit held until Return() (plus at most one slot
// returned immediately when DontWait yields no record), simultaneously rented and
// therefore pooled instances are strictly bounded by EffectiveMaxQueuedApplicationJobs + 1.
internal sealed class ZLinkReceivedStoragePool
{
    private readonly ConcurrentQueue<Received> _available = new();

    internal Received Rent()
    {
        return _available.TryDequeue(out var storage) ? storage : Received.Create();
    }

    internal void Return(Received storage)
    {
        ArgumentNullException.ThrowIfNull(storage);
        storage.Dispose();
        _available.Enqueue(storage);
    }
}
