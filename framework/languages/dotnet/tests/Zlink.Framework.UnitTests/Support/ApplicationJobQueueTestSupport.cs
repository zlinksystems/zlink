using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.UnitTests;

internal static class ApplicationJobQueueTestSupport
{
    /// <summary>Reserves the free permits up to <paramref name="maximum" /> without waiting.</summary>
    internal static ZLinkApplicationJobQueueReservation Reserve(
        this ZLinkApplicationJobQueue queue,
        int maximum
    )
    {
        var reservation = new ZLinkApplicationJobQueueReservation(
            queue,
            ZLinkApplicationJobOrigin.Remote,
            null
        );
        reservation.ReserveAvailable(maximum);
        return reservation;
    }
}

/// <summary>One permit wait of a full queue that ends as a task.</summary>
internal sealed class PermitWaiter()
    : TaskCompletionSource<ZLinkApplicationJobQueueReservation>(
        TaskCreationOptions.RunContinuationsAsynchronously
    ),
        IZLinkPermitReceiver
{
    internal static Task<ZLinkApplicationJobQueueReservation> Join(
        ZLinkApplicationJobQueue queue,
        int maximum,
        CancellationToken cancellationToken = default
    )
    {
        var waiter = new PermitWaiter();
        var reserved = queue.AcquireOrResume(
            waiter,
            maximum,
            cancellationToken,
            ZLinkApplicationJobOrigin.Remote
        );
        Assert.Equal(0, reserved.Count);
        return waiter.Task;
    }

    public bool TryDeliver(ZLinkApplicationJobQueueReservation reservation) =>
        TrySetResult(reservation);

    public void EndWait(Exception reason) => TrySetException(reason);
}

/// <summary>
/// Runs a test action inside a turn of the queue's lane. The queue reads its clock on the
/// lane, so the turn belongs to a real queue call and that call's thread drains the lane.
/// A status turn reads the clock only while the queue is paused.
/// </summary>
internal sealed class LaneClock : TimeProvider
{
    private Action? _next;

    internal void OnNextTurn(Action action) => Volatile.Write(ref _next, action);

    public override long GetTimestamp()
    {
        Interlocked.Exchange(ref _next, null)?.Invoke();
        return System.GetTimestamp();
    }
}
