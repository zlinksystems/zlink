using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests;

internal interface ITestUnderlyingSocket
{
    IZlinkSocket UnderlyingSocket { get; }
}

internal interface ITestUnderlyingMonitor
{
    ISocketMonitor UnderlyingMonitor { get; }
}

internal sealed class TestUnderlyingSocketPoller : IPoller
{
    private readonly IPoller _inner = Systems.Zlink.Zlink.CreatePoller();

    internal static ZLinkProcessExecutionPool.ReceiveSource CreateLease() =>
        ZLinkProcessExecutionPool.CreateReceiveSource(static () =>
            new TestUnderlyingSocketPoller()
        );

    private static IZlinkSocket Unwrap(IZlinkSocket socket) =>
        socket is ITestUnderlyingSocket wrapped ? wrapped.UnderlyingSocket : socket;

    private static ISocketMonitor Unwrap(ISocketMonitor monitor) =>
        monitor is ITestUnderlyingMonitor wrapped ? wrapped.UnderlyingMonitor : monitor;

    private int _lastSocketInterest;

    // The interest the pool applied last to a socket registration.
    internal PollEventFlags LastSocketInterest =>
        (PollEventFlags)Volatile.Read(ref _lastSocketInterest);

    public int Size => _inner.Size;

    public void Add(IZlinkSocket socket, PollEventFlags events, nuint slot)
    {
        _inner.Add(Unwrap(socket), events, slot);
        Volatile.Write(ref _lastSocketInterest, (int)events);
    }

    public void Add(ISocketMonitor monitor, PollEventFlags events, nuint slot) =>
        _inner.Add(Unwrap(monitor), events, slot);

    public void AddFd(int fd, PollEventFlags events, nuint slot) => _inner.AddFd(fd, events, slot);

    public void Add(IZlinkTimer timer, nuint slot) => _inner.Add(timer, slot);

    public void Modify(IZlinkSocket socket, PollEventFlags events)
    {
        _inner.Modify(Unwrap(socket), events);
        Volatile.Write(ref _lastSocketInterest, (int)events);
    }

    public void Modify(ISocketMonitor monitor, PollEventFlags events) =>
        _inner.Modify(Unwrap(monitor), events);

    public void ModifyFd(int fd, PollEventFlags events) => _inner.ModifyFd(fd, events);

    public bool Remove(IZlinkSocket socket) => _inner.Remove(Unwrap(socket));

    public bool Remove(ISocketMonitor monitor) => _inner.Remove(Unwrap(monitor));

    public bool Remove(IZlinkTimer timer) => _inner.Remove(timer);

    public bool Remove(int fd) => _inner.Remove(fd);

    public void Clear() => _inner.Clear();

    public void Close() => _inner.Close();

    internal Action? BeforeWait { get; init; }

    public int Wait(Span<PollEvent> destination, TimeSpan timeout)
    {
        BeforeWait?.Invoke();
        return _inner.Wait(destination, timeout);
    }

    public void Dispose() => _inner.Dispose();

    public ValueTask DisposeAsync() => _inner.DisposeAsync();
}
