namespace Zlink.Framework.Runtime.Streams;

// The Instance Spot execution gate owns all mutations of an incarnation.
internal sealed class ZLinkAdmissionQueue(
    ZLinkAdmissionQueueConfiguration configuration,
    TimeProvider time,
    ulong epoch
)
{
    private const int RateWindowMs = 30_000;
    private const int FallbackWaitPerPositionMs = 1_000;
    private static readonly TimeSpan RateWindow = TimeSpan.FromMilliseconds(RateWindowMs);
    private static readonly TimeSpan ReportValidity = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan PositionInterval = TimeSpan.FromSeconds(5);

    // The mesh-wide FIFO and its indexes. Link and Unlink are the only writers of this group.
    private readonly SortedSet<Waiter> _waiting = new(Waiter.ByOrder);
    private readonly Dictionary<AdmissionConnection, Waiter> _waiters = [];
    private readonly Dictionary<AdmissionConnection, Waiter> _usedTickets = [];
    private readonly Dictionary<AdmissionNodeIdentity, NodeQueue> _nodeQueues = [];
    private readonly SortedSet<Waiter> _expirations = new(Waiter.ByExpiration);

    private readonly Dictionary<AdmissionNodeIdentity, NodeSnapshot> _reports = [];
    private readonly Dictionary<ulong, Permit> _permits = [];
    private readonly Queue<long> _issuances = new();
    private long _lastOrder;
    private ulong _nextPermit;
    internal int RunningPermitCount => _permits.Count;

    internal AdmissionEnqueued Enqueue(AdmissionEnqueue request)
    {
        var now = time.GetUtcNow().ToUnixTimeMilliseconds();
        Prune(now);
        if (!_waiters.TryGetValue(request.Connection, out var waiter))
        {
            waiter = new Waiter(request.Connection, NextOrder());
            Link(waiter);
        }

        Issue(now);
        return new AdmissionEnqueued(
            epoch,
            Deliver(waiter, waiter.Ticket is null ? PositionOf(waiter) : 0)
        );
    }

    internal async ValueTask<AdmissionReported> ReportAsync(
        AdmissionReport report,
        Func<AdmissionOwnerLease[], CancellationToken, ValueTask> reclaimExpiredOwners,
        CancellationToken cancellationToken
    )
    {
        var now = time.GetUtcNow().ToUnixTimeMilliseconds();
        Prune(now);
        var identity = new AdmissionNodeIdentity(report.NodeRid, report.NodeLifecycleGeneration);
        _reports[identity] = new NodeSnapshot(time.GetTimestamp(), report.Limit, report.InFlight);
        foreach (var used in report.UsedTickets)
        {
            var connection = identity.Connection(used);
            if (_waiters.TryGetValue(connection, out var waiter) && waiter.Ticket is not null)
            {
                Forget(connection);
                waiter.Used = true;
                Link(waiter);
            }
        }

        foreach (var ended in report.EndedSessions)
            Forget(identity.Connection(ended));

        var held = report.HeldPermits.ToHashSet();
        foreach (var (id, permit) in _permits)
            if (
                permit.Node == identity
                && permit.RequestSeq <= report.ResolvedRequestSeq
                && !held.Contains(id)
            )
                _permits.Remove(id);
        if (Issue(now) && _permits.Count != 0)
        {
            await reclaimExpiredOwners(PermitOwners(), cancellationToken).ConfigureAwait(false);
            now = time.GetUtcNow().ToUnixTimeMilliseconds();
            Prune(now);
            Issue(now);
        }

        var deliveries = new List<AdmissionDelivery>();
        foreach (var (waiter, position) in PositionedWaitersFromBack())
        {
            if (waiter.Identity != identity)
                continue;
            if (waiter.Ticket is not null)
            {
                if (!waiter.TicketDelivered)
                    deliveries.Add(Deliver(waiter, position));
                continue;
            }

            var estimate = Estimate(position, _issuances.Count);
            if (
                waiter.LastPosition != position
                || waiter.LastEstimate != estimate
                || time.GetElapsedTime(waiter.LastDelivery) >= PositionInterval
            )
                deliveries.Add(Deliver(waiter, position));
        }

        deliveries.Reverse();
        return new AdmissionReported(epoch, deliveries.ToArray());
    }

    internal AdmissionPermitResult Admit(AdmissionPermitRequest request)
    {
        if (request.Epoch != epoch || configuration.GlobalLimit is null)
            return new AdmissionPermitResult(false);

        var now = time.GetUtcNow().ToUnixTimeMilliseconds();
        Prune(now);
        var connection = PermitConnection(request);
        if (!HasValidTicket(connection, now))
            return new AdmissionPermitResult(false);

        if (IsAtLimit)
        {
            Forget(connection);
            Link(new Waiter(connection, NodeFrontOrder(PermitNode(request))));
            return new AdmissionPermitResult(false);
        }

        // Release carries the permit ID without an epoch, so start each incarnation's
        // sequence at its random epoch.
        ulong id;
        do
        {
            id = unchecked(epoch + checked(++_nextPermit));
        } while (id == 0);
        _permits.Add(
            id,
            new Permit(
                PermitNode(request),
                new AdmissionOwnerLease(request.OwnerId, request.LeaseGeneration),
                request.RequestSeq
            )
        );
        return new AdmissionPermitResult(true, id);
    }

    internal void Release(AdmissionPermitRelease request)
    {
        if (
            _permits.TryGetValue(request.PermitId, out var permit)
            && permit.Node
                == new AdmissionNodeIdentity(request.NodeRid, request.NodeLifecycleGeneration)
        )
            _permits.Remove(request.PermitId);
    }

    private bool IsAtLimit => configuration.GlobalLimit is { } limit && _permits.Count >= limit;

    internal AdmissionOwnerLease[] PermitOwnersAtLimit(AdmissionPermitRequest request)
    {
        if (!IsAtLimit || request.Epoch != epoch)
            return [];

        var connection = PermitConnection(request);
        return HasValidTicket(connection, time.GetUtcNow().ToUnixTimeMilliseconds())
            ? PermitOwners()
            : [];
    }

    private bool HasValidTicket(AdmissionConnection connection, long now) =>
        _waiters.TryGetValue(connection, out var waiter)
            && waiter.Ticket is not null
            && waiter.ExpiresAt > now
        || _usedTickets.TryGetValue(connection, out var used) && used.ExpiresAt > now;

    private static AdmissionNodeIdentity PermitNode(AdmissionPermitRequest request) =>
        new(request.NodeRid, request.NodeLifecycleGeneration);

    private static AdmissionConnection PermitConnection(AdmissionPermitRequest request) =>
        new(
            request.NodeRid,
            request.NodeLifecycleGeneration,
            request.StreamName,
            request.SessionRid,
            request.SessionId
        );

    private AdmissionOwnerLease[] PermitOwners() =>
        _permits.Values.Select(static permit => permit.Owner).Distinct().ToArray();

    internal void ReclaimOwner(AdmissionOwnerLease owner)
    {
        foreach (var (id, permit) in _permits)
            if (permit.Owner == owner)
                _permits.Remove(id);
    }

    private bool Issue(long now)
    {
        var globalBudget = configuration.GlobalLimit is { } limit
            ? (long)limit - _permits.Count - (_waiting.Count - CountWithoutTicket())
            : long.MaxValue;
        while (NextToIssue() is (var waiter, var report))
        {
            if (globalBudget <= 0)
                return true;

            Unlink(waiter);
            waiter.ExpiresAt = now + ZLinkAdmissionTicket.LifetimeMs;
            waiter.Ticket = configuration.Ticket.Sign(waiter.Connection, epoch, waiter.ExpiresAt);
            Link(waiter);
            report.Issued++;
            globalBudget--;
            _issuances.Enqueue(time.GetTimestamp());
        }
        return false;
    }

    // The oldest waiter without a ticket among the nodes that have a budget.
    private (Waiter Waiter, NodeSnapshot Report)? NextToIssue()
    {
        (Waiter Waiter, NodeSnapshot Report)? next = null;
        foreach (var (identity, queue) in _nodeQueues)
            if (
                queue.WithoutTicket.Min is { } first
                && (next is null || Waiter.ByOrder.Compare(first, next.Value.Waiter) < 0)
                && _reports.TryGetValue(identity, out var report)
                && Budget(report.Limit, report.InFlight, report.Issued) != 0
            )
                next = (first, report);
        return next;
    }

    internal static int Budget(int limit, int inFlight, int issued) =>
        (int)Math.Max(0, (long)limit - inFlight - issued);

    internal static int Estimate(int position, int issuances) =>
        (int)
            Math.Min(
                int.MaxValue,
                issuances == 0
                    ? (long)position * FallbackWaitPerPositionMs
                    : ((long)position * RateWindowMs + issuances - 1) / issuances
            );

    private AdmissionDelivery Deliver(Waiter waiter, int position)
    {
        var connection = waiter.Connection;
        if (waiter.Ticket is { } ticket)
        {
            waiter.TicketDelivered = true;
            return new AdmissionDelivery(
                connection.StreamName,
                connection.SessionRid,
                "ticket",
                Ticket: ticket,
                ExpiresInMs: ZLinkAdmissionTicket.LifetimeMs,
                SessionId: connection.SessionId
            );
        }

        var estimate = Estimate(position, _issuances.Count);
        waiter.LastPosition = position;
        waiter.LastEstimate = estimate;
        waiter.LastDelivery = time.GetTimestamp();
        return new AdmissionDelivery(
            connection.StreamName,
            connection.SessionRid,
            "position",
            position,
            estimate,
            SessionId: connection.SessionId
        );
    }

    private int PositionOf(Waiter target)
    {
        foreach (var (waiter, position) in PositionedWaitersFromBack())
            if (waiter == target)
                return position;
        throw new InvalidOperationException("The admission queue waiter is missing.");
    }

    // Counted from the back, where a new waiter is.
    private IEnumerable<(Waiter Waiter, int Position)> PositionedWaitersFromBack()
    {
        var position = CountWithoutTicket();
        foreach (var waiter in _waiting.Reverse())
            yield return (waiter, waiter.Ticket is null ? position-- : 0);
    }

    private int CountWithoutTicket()
    {
        var count = 0;
        foreach (var queue in _nodeQueues.Values)
            count += queue.WithoutTicket.Count;
        return count;
    }

    private void Prune(long now)
    {
        while (_issuances.TryPeek(out var issuedAt) && time.GetElapsedTime(issuedAt) >= RateWindow)
            _issuances.Dequeue();

        foreach (var (identity, report) in _reports)
            if (time.GetElapsedTime(report.Timestamp) > ReportValidity)
                _reports.Remove(identity);

        while (_expirations.Min is { } waiter && waiter.ExpiresAt <= now)
            Unlink(waiter);
    }

    private (long Arrival, long Returned) NextOrder() => (++_lastOrder, 0);

    // A waiter put in front of another one of its node takes that waiter's arrival and a lower
    // returned value, so it stays between the same neighbors.
    private (long Arrival, long Returned) NodeFrontOrder(AdmissionNodeIdentity identity) =>
        _nodeQueues.TryGetValue(identity, out var queue)
            ? (queue.Waiting.Min!.Order.Arrival, -++_lastOrder)
            : NextOrder();

    private void Forget(AdmissionConnection connection)
    {
        if (_waiters.TryGetValue(connection, out var waiter))
            Unlink(waiter);
        if (_usedTickets.TryGetValue(connection, out var used))
            Unlink(used);
    }

    // Ticket, ExpiresAt and Used select the indexes, so they change only while unlinked.
    private void Link(Waiter waiter)
    {
        if (waiter.Ticket is not null)
            _expirations.Add(waiter);
        if (waiter.Used)
        {
            _usedTickets.Add(waiter.Connection, waiter);
            return;
        }

        _waiters.Add(waiter.Connection, waiter);
        _waiting.Add(waiter);
        if (!_nodeQueues.TryGetValue(waiter.Identity, out var queue))
            _nodeQueues.Add(waiter.Identity, queue = new NodeQueue());
        queue.Waiting.Add(waiter);
        if (waiter.Ticket is null)
            queue.WithoutTicket.Add(waiter);
    }

    private void Unlink(Waiter waiter)
    {
        if (waiter.Ticket is not null)
            _expirations.Remove(waiter);
        if (waiter.Used)
        {
            _usedTickets.Remove(waiter.Connection);
            return;
        }

        _waiters.Remove(waiter.Connection);
        _waiting.Remove(waiter);
        var queue = _nodeQueues[waiter.Identity];
        queue.Waiting.Remove(waiter);
        queue.WithoutTicket.Remove(waiter);
        if (queue.Waiting.Count == 0)
            _nodeQueues.Remove(waiter.Identity);
    }

    private sealed class NodeQueue
    {
        internal SortedSet<Waiter> Waiting { get; } = new(Waiter.ByOrder);
        internal SortedSet<Waiter> WithoutTicket { get; } = new(Waiter.ByOrder);
    }

    private sealed class Waiter(AdmissionConnection connection, (long Arrival, long Returned) order)
    {
        internal static readonly Comparer<Waiter> ByOrder = Comparer<Waiter>.Create(
            static (left, right) => left.Order.CompareTo(right.Order)
        );
        internal static readonly Comparer<Waiter> ByExpiration = Comparer<Waiter>.Create(
            static (left, right) =>
                (left.ExpiresAt, left.Order).CompareTo((right.ExpiresAt, right.Order))
        );

        internal AdmissionConnection Connection { get; } = connection;
        internal AdmissionNodeIdentity Identity { get; } =
            new(connection.NodeRid, connection.NodeLifecycleGeneration);
        internal (long Arrival, long Returned) Order { get; } = order;
        internal string? Ticket { get; set; }
        internal long ExpiresAt { get; set; }
        internal bool Used { get; set; }
        internal bool TicketDelivered { get; set; }
        internal int LastPosition { get; set; }
        internal int LastEstimate { get; set; }
        internal long LastDelivery { get; set; }
    }

    private sealed record NodeSnapshot(long Timestamp, int Limit, int InFlight)
    {
        internal int Issued { get; set; }
    }

    private sealed record Permit(
        AdmissionNodeIdentity Node,
        AdmissionOwnerLease Owner,
        ulong RequestSeq
    );
}

internal readonly record struct AdmissionNodeIdentity(string NodeRid, ulong Generation)
{
    internal AdmissionConnection Connection(AdmissionSession session) =>
        new(NodeRid, Generation, session.StreamName, session.SessionRid, session.SessionId);
}

internal readonly record struct AdmissionOwnerLease(string OwnerId, ulong Generation);
