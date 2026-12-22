using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests;

internal interface ITestUnderlyingSocket
{
    IZlinkSocket UnderlyingSocket { get; }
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

    public int Size => _inner.Size;

    public void Add(IZlinkSocket socket, PollEventFlags events, nuint slot) =>
        _inner.Add(Unwrap(socket), events, slot);

    public void Add(ISocketMonitor monitor, PollEventFlags events, nuint slot) =>
        _inner.Add(monitor, events, slot);

    public void AddFd(int fd, PollEventFlags events, nuint slot) => _inner.AddFd(fd, events, slot);

    public void Add(IZlinkTimer timer, nuint slot) => _inner.Add(timer, slot);

    public void Modify(IZlinkSocket socket, PollEventFlags events) =>
        _inner.Modify(Unwrap(socket), events);

    public void Modify(ISocketMonitor monitor, PollEventFlags events) =>
        _inner.Modify(monitor, events);

    public void ModifyFd(int fd, PollEventFlags events) => _inner.ModifyFd(fd, events);

    public bool Remove(IZlinkSocket socket) => _inner.Remove(Unwrap(socket));

    public bool Remove(ISocketMonitor monitor) => _inner.Remove(monitor);

    public bool Remove(IZlinkTimer timer) => _inner.Remove(timer);

    public bool Remove(int fd) => _inner.Remove(fd);

    public void Clear() => _inner.Clear();

    public void Close() => _inner.Close();

    public int Wait(Span<PollEvent> destination, TimeSpan timeout) =>
        _inner.Wait(destination, timeout);

    public void Dispose() => _inner.Dispose();

    public ValueTask DisposeAsync() => _inner.DisposeAsync();
}
