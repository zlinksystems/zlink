using System.Collections;

namespace Zlink.Framework.Runtime.Execution;

/// <summary>
/// Stores serial work without allocating while an item is appended.
/// </summary>
internal sealed class ZLinkSerialWorkQueue : IEnumerable<ZLinkSerialWorkItem>
{
    private ZLinkSerialWorkItem? _head;
    private ZLinkSerialWorkItem? _tail;
    private int _version;
    private ZLinkSerialWorkItem? _publicationCursor;
    private ZLinkSerialWorkItem? _publicationTail;
    private ZLinkSerialWorkItem? _publicationHead;

    // The caller serializes publishers. Neither publication nor its tail
    // changes the mutable prefix, its Count or its enumeration version.
    internal void Publish(ZLinkSerialWorkItem item)
    {
        if (_publicationTail is null)
        {
            var sentinel = new ZLinkSerialWorkItem(mailbox: null);
            Volatile.Write(ref _publicationCursor, sentinel);
            Volatile.Write(ref _publicationHead, sentinel);
            _publicationTail = sentinel;
        }
        Volatile.Write(ref _publicationTail.PublicationNext, item);
        _publicationTail = item;
    }

    internal void ImportPublished(Action<ZLinkSerialWorkItem>? import = null)
    {
        if (_publicationCursor is null)
            return;
        while (Volatile.Read(ref _publicationCursor.PublicationNext) is { } item)
        {
            if (import is null)
                Enqueue(item);
            else
                import(item);
            // Keep the publication visible until import hands it to the queue.
            // The callback can adopt the sealed publisher's remaining records;
            // only advance if this is still the cursor's next publication.
            if (ReferenceEquals(Volatile.Read(ref _publicationCursor.PublicationNext), item))
                Volatile.Write(ref _publicationCursor, item);
        }
        // Managed readers retain their own immutable publication links. Only
        // the gate advances this cursor; a publisher never edits old links.
        while (
            _publicationHead is { } head
            && !ReferenceEquals(head, _publicationCursor)
            && head.PublicationNext is { } next
            && next.Next is null
        )
            Volatile.Write(ref _publicationHead, next);
    }

    internal bool AnyPublishedOrQueued(Func<ZLinkSerialWorkItem, bool> predicate)
    {
        var head = Volatile.Read(ref _publicationHead);
        var imported = Volatile.Read(ref _publicationCursor);
        var unpublishedPrefix = ReferenceEquals(head, imported);
        var item = head is null ? null : Volatile.Read(ref head.PublicationNext);
        while (item is not null)
        {
            if ((unpublishedPrefix || item.Next is not null) && predicate(item))
                return true;
            if (ReferenceEquals(item, imported))
                unpublishedPrefix = true;
            item = Volatile.Read(ref item.PublicationNext);
        }
        return false;
    }

    // The sealed publisher has stopped and its preceding records have been
    // imported (or handed to the current import callback). Attach restored
    // records before recording their handoff in the publication cursor.
    internal void Adopt(ZLinkSerialWorkItem item)
    {
        item.PublicationNext = null;
        Publish(item);
        Enqueue(item);
        Volatile.Write(ref _publicationCursor, item);
    }

    // A standalone queue publishes nothing. When it gains a shared consumer, its waiting records
    // enter a new publication list, because a scan outside the gate reads only that list.
    internal void PublishWaiting()
    {
        if (Count == 0)
            return;
        _publicationHead = _publicationCursor = _publicationTail = null;
        for (var waiting = Count; waiting > 0; waiting--)
        {
            TryDequeue(out var item);
            Adopt(item);
        }
    }

    public int Count { get; private set; }
    internal ZLinkSerialWorkItem? Head => _head;

    internal ZLinkSerialWorkItem? PendingTail =>
        _publicationTail is { } published
        && (
            !ReferenceEquals(published, Volatile.Read(ref _publicationCursor))
            || Volatile.Read(ref published.Next) is not null
        )
            ? published
            : Volatile.Read(ref _tail);

    public void Enqueue(ZLinkSerialWorkItem item)
    {
        ArgumentNullException.ThrowIfNull(item);
        EnsureConsistentState();
        if (item.Next is not null)
            throw new InvalidOperationException(
                "ZLink serial work is already attached to a queue."
            );

        var nextCount = checked(Count + 1);
        if (_tail is not null && !ReferenceEquals(_tail.Next, _tail))
            throw new InvalidOperationException("ZLink serial work queue tail is corrupt.");

        if (_tail is null)
            _head = item;
        else
            _tail.Next = item;

        // A self-link marks the attached tail. Every attached item therefore
        // has a non-null link, including a one-item queue, so another queue
        // cannot attach the same item at the same time.
        item.Next = item;
        _tail = item;
        Count = nextCount;
        unchecked
        {
            _version++;
        }
    }

    internal void InsertAfter(ZLinkSerialWorkItem item, ZLinkSerialWorkItem? previous)
    {
        EnsureConsistentState();
        if (item.Next is not null)
            throw new InvalidOperationException(
                "ZLink serial work is already attached to a queue."
            );
        var next =
            previous is null ? _head
            : ReferenceEquals(previous.Next, previous) ? null
            : previous.Next;
        item.Next = next ?? item;
        if (previous is null)
            _head = item;
        else
            previous.Next = item;
        if (next is null)
            _tail = item;
        Count = checked(Count + 1);
        unchecked
        {
            _version++;
        }
    }

    public bool TryDequeue(out ZLinkSerialWorkItem item)
    {
        EnsureConsistentState();
        if (_head is null)
        {
            item = null!;
            return false;
        }

        item = _head;
        Remove(item, previous: null);
        return true;
    }

    internal bool TryDequeueMatching(
        Func<ZLinkSerialWorkItem, bool> predicate,
        out ZLinkSerialWorkItem item
    )
    {
        EnsureConsistentState();
        ZLinkSerialWorkItem? previous = null;
        var current = _head;
        while (current is not null)
        {
            var next = ReferenceEquals(current.Next, current) ? null : current.Next;
            if (predicate(current))
            {
                Remove(current, previous);
                item = current;
                return true;
            }
            previous = current;
            current = next;
        }
        item = null!;
        return false;
    }

    // The selector supplies the predecessor from the same serialized traversal.
    internal void Remove(ZLinkSerialWorkItem item, ZLinkSerialWorkItem? previous)
    {
        EnsureConsistentState();
        var link =
            item.Next
            ?? throw new InvalidOperationException("ZLink serial work queue link is corrupt.");
        var next = ReferenceEquals(link, item) ? null : link;
        if (previous is null)
            _head = next;
        else
            previous.Next = next ?? previous;
        if (ReferenceEquals(_tail, item))
            _tail = previous;
        item.Next = null;
        Count--;
        unchecked
        {
            _version++;
        }
    }

    public void Clear()
    {
        EnsureConsistentState();
        if (_head is null)
            return;

        var current = _head;
        while (current is not null)
        {
            var link =
                current.Next
                ?? throw new InvalidOperationException("ZLink serial work queue link is corrupt.");
            var next = ReferenceEquals(link, current) ? null : link;
            current.Next = null;
            current = next;
        }

        _head = null;
        _tail = null;
        Count = 0;
        unchecked
        {
            _version++;
        }
    }

    public Enumerator GetEnumerator() => new(this);

    IEnumerator<ZLinkSerialWorkItem> IEnumerable<ZLinkSerialWorkItem>.GetEnumerator() =>
        GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    private void EnsureConsistentState()
    {
        if ((_head is null) != (_tail is null) || (Count == 0) != (_head is null))
            throw new InvalidOperationException("ZLink serial work queue state is corrupt.");
    }

    internal struct Enumerator : IEnumerator<ZLinkSerialWorkItem>
    {
        private readonly ZLinkSerialWorkQueue _queue;
        private readonly int _version;
        private ZLinkSerialWorkItem? _next;
        private ZLinkSerialWorkItem? _current;

        internal Enumerator(ZLinkSerialWorkQueue queue)
        {
            _queue = queue;
            _version = queue._version;
            _next = queue._head;
            _current = null;
        }

        public ZLinkSerialWorkItem Current =>
            _current
            ?? throw new InvalidOperationException(
                "The ZLink serial work queue enumerator is not positioned on an item."
            );

        object IEnumerator.Current => Current;

        public bool MoveNext()
        {
            if (_version != _queue._version)
                throw new InvalidOperationException(
                    "The ZLink serial work queue changed during enumeration."
                );
            if (_next is null)
            {
                _current = null;
                return false;
            }

            _current = _next;
            var link =
                _current.Next
                ?? throw new InvalidOperationException("ZLink serial work queue link is corrupt.");
            _next = ReferenceEquals(link, _current) ? null : link;
            return true;
        }

        public void Reset() => throw new NotSupportedException();

        public void Dispose() { }
    }
}
