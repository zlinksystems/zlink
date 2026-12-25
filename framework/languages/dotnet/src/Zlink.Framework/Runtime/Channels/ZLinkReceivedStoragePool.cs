using System.Collections.Concurrent;

namespace Zlink.Framework.Runtime.Channels;

// A Received instance owns native message parts until it is returned. The pool
// is used only by ZLinkChannelReceiveLoop.RunClientServerLoop where no consumer
// retains the storage after dispatch or rejection completes. A record
// keeps its instance while it waits for its handler and while the handler runs, so
// the host's job memory limit and the running handlers bound the pooled instances.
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
