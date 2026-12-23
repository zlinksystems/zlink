// SPDX-License-Identifier: MPL-2.0

using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

public static partial class ZlinkPoll
{
    private static readonly Func<IZlinkSocket, IntPtr> SocketHandle =
        static socket => SocketInterop.RequireSocket(socket, "sockets").Handle;

    private static readonly Func<ISocketMonitor, IntPtr> MonitorHandle =
        static monitor => SocketInterop.RequireMonitor(monitor, "monitors").Handle;

    private static int PollCore(IReadOnlyList<IZlinkSocket> sockets,
        int timeoutMs)
    {
        if (sockets == null)
            throw new ArgumentNullException(nameof(sockets));
        return PollSourcesCore(sockets, SocketHandle, null, default, timeoutMs,
            writeRevents: false);
    }

    private static int PollCore(IReadOnlyList<IZlinkSocket> sockets,
        IReadOnlyList<PollEventFlags> events, Span<PollEventFlags> revents,
        int timeoutMs)
    {
        if (sockets == null)
            throw new ArgumentNullException(nameof(sockets));
        return PollSourcesCore(sockets, SocketHandle, events, revents, timeoutMs,
            writeRevents: true);
    }

    private static int PollCore(IReadOnlyList<ISocketMonitor> monitors,
        int timeoutMs)
    {
        if (monitors == null)
            throw new ArgumentNullException(nameof(monitors));
        return PollSourcesCore(monitors, MonitorHandle, null, default, timeoutMs,
            writeRevents: false);
    }

    private static int PollCore(IReadOnlyList<ISocketMonitor> monitors,
        IReadOnlyList<PollEventFlags> events, Span<PollEventFlags> revents,
        int timeoutMs)
    {
        if (monitors == null)
            throw new ArgumentNullException(nameof(monitors));
        return PollSourcesCore(monitors, MonitorHandle, events, revents, timeoutMs,
            writeRevents: true);
    }

    private static int PollSourcesCore<TSource>(IReadOnlyList<TSource> sources,
        Func<TSource, IntPtr> handleOf, IReadOnlyList<PollEventFlags>? events,
        Span<PollEventFlags> revents, int timeoutMs, bool writeRevents)
    {
        var count = sources.Count;
        ValidatePollBuffers(count, events, revents, writeRevents);
        if (count <= 0)
            return 0;

        long boundedTimeoutMs = Math.Max(0, timeoutMs);
        return OperatingSystem.IsWindows()
            ? PollWindows(sources, handleOf, count, events, revents,
                boundedTimeoutMs, writeRevents)
            : PollUnix(sources, handleOf, count, events, revents,
                boundedTimeoutMs, writeRevents);
    }

    private static int PollWindows<TSource>(IReadOnlyList<TSource> sources,
        Func<TSource, IntPtr> handleOf, int count,
        IReadOnlyList<PollEventFlags>? events, Span<PollEventFlags> revents,
        long timeoutMs, bool writeRevents)
    {
        var items = ThreadItems<ZlinkPollItemWindows>.Take(count);
        try
        {
            for (var i = 0; i < count; i++)
            {
                items[i].Socket = handleOf(sources[i]);
                items[i].Fd = 0;
                items[i].Events = (short)(events == null
                    ? PollEventFlags.PollIn
                    : events[i]);
                items[i].Revents = 0;
            }

            var rc = NativeMethods.zlink_poll(items, count, timeoutMs,
                out var error);
            if (rc < 0)
                throw ZlinkException.CreateConfigException((ConfigResult)error);
            if (writeRevents)
                for (var i = 0; i < count; i++)
                    revents[i] = (PollEventFlags)items[i].Revents;
            return rc;
        }
        finally
        {
            ThreadItems<ZlinkPollItemWindows>.Return(items);
        }
    }

    private static int PollUnix<TSource>(IReadOnlyList<TSource> sources,
        Func<TSource, IntPtr> handleOf, int count,
        IReadOnlyList<PollEventFlags>? events, Span<PollEventFlags> revents,
        long timeoutMs, bool writeRevents)
    {
        var items = ThreadItems<ZlinkPollItemUnix>.Take(count);
        try
        {
            for (var i = 0; i < count; i++)
            {
                items[i].Socket = handleOf(sources[i]);
                items[i].Fd = 0;
                items[i].Events = (short)(events == null
                    ? PollEventFlags.PollIn
                    : events[i]);
                items[i].Revents = 0;
            }

            var rc = NativeMethods.zlink_poll(items, count, timeoutMs,
                out var error);
            if (rc < 0)
                throw ZlinkException.CreateConfigException((ConfigResult)error);
            if (writeRevents)
                for (var i = 0; i < count; i++)
                    revents[i] = (PollEventFlags)items[i].Revents;
            return rc;
        }
        finally
        {
            ThreadItems<ZlinkPollItemUnix>.Return(items);
        }
    }

    private static void ValidatePollBuffers(int count,
        IReadOnlyList<PollEventFlags>? events, Span<PollEventFlags> revents,
        bool writeRevents)
    {
        if (events != null && events.Count < count)
            throw new ArgumentException("events length is too small.",
                nameof(events));
        if (writeRevents && revents.Length < count)
            throw new ArgumentException("revents length is too small.",
                nameof(revents));
    }

    /// <summary>
    /// The native poll items a thread reuses. The lists given to Poll are application
    /// code and may poll again while the outer call fills its items, so the array leaves
    /// the field while it is lent and a nested call gets its own.
    /// </summary>
    private static class ThreadItems<TItem> where TItem : struct
    {
        [ThreadStatic] private static TItem[]? _items;

        internal static TItem[] Take(int count)
        {
            var items = _items;
            _items = null;
            return items != null && items.Length >= count
                ? items
                : new TItem[count];
        }

        internal static void Return(TItem[] items)
        {
            _items = items;
        }
    }
}
