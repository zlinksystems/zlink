// SPDX-License-Identifier: MPL-2.0

using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

internal sealed class Poller : IPoller
{
    private State? _state = new(CreateHandle());

    public int Size
    {
        get
        {
            using var reader = Enter();
            int size = NativeMethods.zlink_poller_size(reader.State.Handle, out var error);
            if (size < 0)
                throw ZlinkException.CreateConfigException((ConfigResult)error);
            return size;
        }
    }

    public void Add(IZlinkSocket socket, PollEventFlags events, nuint slot) =>
        Configure(socket, events, slot);

    public void Modify(IZlinkSocket socket, PollEventFlags events) =>
        Configure(socket, events, null);

    private void Configure(IZlinkSocket socket, PollEventFlags events, nuint? slot)
    {
        using var reader = Enter();
        var source = SocketInterop.RequireSocket(socket, nameof(socket));
        EnumValidation.EnsurePollEvents(events, nameof(events));
        var handle = source.Handle;
        var completion = (events & PollEventFlags.PollCompletion) != 0
            ? source.Kernel.Completion : null;
        var state = reader.State;
        int rc = slot.HasValue
            ? NativeMethods.zlink_poller_add(state.Handle, handle,
                SlotToUserData(slot.Value), (short)events)
            : NativeMethods.zlink_poller_modify(state.Handle, handle, (short)events);
        ZlinkException.ThrowConfigIfError(rc);
        state.Update(source, new PollItem(source, handle, completion));
    }

    public void Add(ISocketMonitor monitor, PollEventFlags events, nuint slot)
    {
        using var reader = Enter();
        var source = SocketInterop.RequireMonitor(monitor, nameof(monitor));
        var handle = source.Handle;
        ZlinkException.ThrowConfigIfError(NativeMethods.zlink_poller_add(
            reader.State.Handle, handle, SlotToUserData(slot), (short)events));
        reader.State.Update(source, new PollItem(source, handle, null));
    }

    public void AddFd(int fd, PollEventFlags events, nuint slot)
    {
        using var reader = Enter();
        EnumValidation.EnsurePollEvents(events, nameof(events));
        ZlinkException.ThrowConfigIfError(NativeMethods.zlink_poller_add_fd(
            reader.State.Handle, fd, SlotToUserData(slot), (short)events));
    }

    public void Add(IZlinkTimer timer, nuint slot)
    {
        using var reader = Enter();
        var source = SocketInterop.RequireTimer(timer, nameof(timer));
        var handle = source.Handle;
        ZlinkException.ThrowConfigIfError(NativeMethods.zlink_poller_add_timer(
            reader.State.Handle, handle, SlotToUserData(slot)));
        reader.State.Update(source, new PollItem(source, handle, null));
    }

    public void Modify(ISocketMonitor monitor, PollEventFlags events)
    {
        using var reader = Enter();
        var source = SocketInterop.RequireMonitor(monitor, nameof(monitor));
        ZlinkException.ThrowConfigIfError(NativeMethods.zlink_poller_modify(
            reader.State.Handle, source.Handle, (short)events));
    }

    public void ModifyFd(int fd, PollEventFlags events)
    {
        using var reader = Enter();
        EnumValidation.EnsurePollEvents(events, nameof(events));
        ZlinkException.ThrowConfigIfError(NativeMethods.zlink_poller_modify_fd(
            reader.State.Handle, fd, (short)events));
    }

    public bool Remove(IZlinkSocket socket)
    {
        using var reader = Enter();
        var source = SocketInterop.RequireSocket(socket, nameof(socket));
        var state = reader.State;
        // A closed source remains registered and pinned by Core until remove.
        var handle = state.FindHandle(source) ?? source.Handle;
        return state.Remove(source, NativeMethods.zlink_poller_remove(state.Handle, handle));
    }

    public bool Remove(ISocketMonitor monitor)
    {
        using var reader = Enter();
        var source = SocketInterop.RequireMonitor(monitor, nameof(monitor));
        var state = reader.State;
        return state.Remove(source, NativeMethods.zlink_poller_remove(
            state.Handle, state.FindHandle(source) ?? source.Handle));
    }

    public bool Remove(IZlinkTimer timer)
    {
        using var reader = Enter();
        var source = SocketInterop.RequireTimer(timer, nameof(timer));
        return reader.State.Remove(source, NativeMethods.zlink_poller_remove_timer(
            reader.State.Handle, source.Handle));
    }

    public bool Remove(int fd)
    {
        using var reader = Enter();
        return Removed(NativeMethods.zlink_poller_remove_fd(reader.State.Handle, fd));
    }

    private static bool Removed(int rc)
    {
        if ((ConfigResult)rc == ConfigResult.NotFound)
            return false;
        ZlinkException.ThrowConfigIfError(rc);
        return true;
    }

    public void Clear() => Destroy(true, clear: true);

    public void Close() => Dispose();

    public int Wait(Span<PollEvent> destination, TimeSpan timeout)
    {
        using var reader = Enter();
        var state = reader.State;
        var items = state.Items;
        // A second native call may start while the previous one is mapping
        // its events. Only the current reader can use this buffer.
        var buffer = Interlocked.Exchange(ref state.Scratch, null);
        if (buffer is null || buffer.Events.Length < destination.Length)
            buffer = new WaitBuffer(destination.Length);
        try
        {
            return WaitCore(state, items, buffer, destination, timeout);
        }
        finally
        {
            Interlocked.CompareExchange(ref state.Scratch, buffer, null);
        }
    }

    private static unsafe int WaitCore(State state, PollItem[] items,
        WaitBuffer scratch, Span<PollEvent> destination, TimeSpan timeout)
    {
        var events = scratch.Events;
        var timeoutMs = ToTimeoutMilliseconds(timeout);
        var deadline = timeoutMs > 0 ? Environment.TickCount64 + timeoutMs : 0;
        while (true)
        {
            int ready, error;
            fixed (ZlinkPollerEvent* buffer = events)
                ready = NativeMethods.zlink_poller_wait_pinned(state.Handle, buffer,
                    destination.Length, timeoutMs, out error);
            if (ready < 0)
            {
                var errno = NativeMethods.GetLastPInvokeError();
                if (ZlinkException.IsTerminationError(errno))
                    foreach (var item in items)
                        item.Completion?.FailPublicWaitTerminated();
                throw new ZlinkConfigException((ConfigResult)error, errno);
            }
            if (ready == 0)
                return 0;

            using var replies = new CompletionOwner.ReplyBatch(scratch.Replies, ready);
            var written = 0;
            for (var i = 0; i < ready; i++)
            {
                var nativeEvent = events[i];
                const PollEventFlags progress = PollEventFlags.PollCompletion |
                    PollEventFlags.PollOut | PollEventFlags.PollErr;
                if ((nativeEvent.Events & (short)progress) != 0
                    && FindCompletion(items, nativeEvent.Socket) is { } completion
                    && completion.Drain(state, replies).TotalCount == 0)
                {
                    nativeEvent.Events &= unchecked((short)~(short)PollEventFlags.PollCompletion);
                }
                if (nativeEvent.Events != 0)
                    destination[written++] = MapEvent(nativeEvent);
            }
            if (written != 0 || timeoutMs == 0 || state.Retired)
                return written;

            // An empty drain consumes no progress. Keep the original deadline.
            if (timeoutMs > 0)
            {
                var remaining = deadline - Environment.TickCount64;
                if (remaining <= 0)
                    return 0;
                timeoutMs = (int)Math.Min(remaining, int.MaxValue);
            }
        }
    }

    private static CompletionOwner? FindCompletion(PollItem[] items, IntPtr handle)
    {
        int low = 0;
        int high = items.Length - 1;
        long key = handle.ToInt64();
        while (low <= high)
        {
            int middle = low + (high - low) / 2;
            PollItem item = items[middle];
            long candidate = item.Handle.ToInt64();
            if (candidate == key)
                return item.Completion;
            if (candidate < key)
                low = middle + 1;
            else
                high = middle - 1;
        }
        return null;
    }

    public void Dispose()
    {
        Destroy(true);
        GC.SuppressFinalize(this);
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    ~Poller() => Destroy(false);

    private void Destroy(bool throwOnError, bool clear = false)
    {
        var state = Volatile.Read(ref _state);
        if (state is null)
        {
            if (clear)
                throw new ObjectDisposedException(nameof(Poller));
            return;
        }
        var handle = state.Handle;
        int rc = NativeMethods.zlink_poller_destroy(ref handle);
        if (rc != 0)
        {
            if (throwOnError)
                throw ZlinkException.CreateCloseException((CloseResult)rc);
            return;
        }
        state.Retire();
        Volatile.Write(ref _state, null);
        if (clear)
            Volatile.Write(ref _state, new State(CreateHandle()));
    }

    private Reader Enter()
    {
        var state = Volatile.Read(ref _state);
        if (state is null || !state.TryEnter())
            throw new ObjectDisposedException(nameof(Poller));
        return new Reader(this, state);
    }

    private readonly ref struct Reader(Poller poller, State state)
    {
        internal State State => state;

        public void Dispose()
        {
            state.Exit();
            GC.KeepAlive(poller);
        }
    }

    // Core owns masks, slots and fd registrations. Managed snapshots retain
    // the source wrappers and identify the completion queue for each event.
    private sealed record PollItem(object Source, IntPtr Handle, CompletionOwner? Completion);

    // The same reader owns the native events and all successful async
    // replies until publication, including when a later drain fails.
    private sealed class WaitBuffer(int capacity)
    {
        internal readonly ZlinkPollerEvent[] Events = new ZlinkPollerEvent[capacity];
        internal readonly List<CompletionOwner.ReplyResult> Replies = new();
    }

    private sealed class State(IntPtr handle)
    {
        internal readonly IntPtr Handle = handle;
        internal WaitBuffer? Scratch;
        private PollItem[] _items = Array.Empty<PollItem>();
        internal PollItem[] Items => Volatile.Read(ref _items);

        // The sign bit requests cleanup. Only the transition to that bit
        // with zero readers releases the managed registrations.
        private int _readers;
        internal bool Retired => Volatile.Read(ref _readers) < 0;

        internal bool TryEnter()
        {
            int count;
            do
            {
                count = Volatile.Read(ref _readers);
                if (count < 0)
                    return false;
            } while (Interlocked.CompareExchange(ref _readers, count + 1, count) != count);
            return true;
        }

        internal void Exit()
        {
            if (Interlocked.Decrement(ref _readers) == int.MinValue)
                Cleanup();
        }

        internal void Retire()
        {
            if (Interlocked.Or(ref _readers, int.MinValue) == 0)
                Cleanup();
        }

        private void Cleanup()
        {
            foreach (var item in _items)
                item.Completion?.ReleasePublic(this);
            _items = Array.Empty<PollItem>();
            Scratch = null;
        }

        internal IntPtr? FindHandle(object source)
        {
            foreach (var item in Items)
                if (ReferenceEquals(item.Source, source))
                    return item.Handle;
            return null;
        }

        internal bool Remove(object source, int rc)
        {
            if (!Removed(rc))
                return false;
            Update(source, null);
            return true;
        }

        internal void Update(object source, PollItem? replacement)
        {
            while (true)
            {
                var current = Items;
                int index = 0;
                while (index < current.Length && !ReferenceEquals(current[index].Source, source))
                    ++index;
                var prior = index < current.Length ? current[index] : null;
                if (prior == replacement)
                    return;
                var next = new PollItem[current.Length + (prior is null ? 1 : replacement is null ? -1 : 0)];
                Array.Copy(current, next, index);
                if (replacement is not null)
                    next[index] = replacement;
                if (prior is not null)
                    Array.Copy(current, index + 1, next, replacement is null ? index : index + 1,
                        current.Length - index - 1);
                if (replacement is not null && prior?.Handle != replacement.Handle)
                    Array.Sort(next, static (left, right) =>
                        left.Handle.ToInt64().CompareTo(right.Handle.ToInt64()));
                if (Interlocked.CompareExchange(ref _items, next, current) != current)
                    continue;
                prior?.Completion?.ReleasePublic(this);
                replacement?.Completion?.PublishPublic(this);
                return;
            }
        }
    }

    private static List<string> GetMissingExports()
    {
        return NativeLibraryLoader.GetMissingExports(
            NativeMethods.RequiredPollerExports);
    }

    private static int ToTimeoutMilliseconds(TimeSpan timeout)
    {
        if (timeout < TimeSpan.Zero)
            return -1;
        var millis = timeout.TotalMilliseconds;
        if (millis > int.MaxValue)
            return int.MaxValue;
        return (int)Math.Ceiling(millis);
    }

    private static PollEvent MapEvent(ZlinkPollerEvent nativeEvent)
    {
        var sourceKind = (PollSourceKind)nativeEvent.MonitorSourceKind;
        var fd = sourceKind == PollSourceKind.Fd ? nativeEvent.Fd : 0;
        return new PollEvent(sourceKind, UserDataToSlot(nativeEvent.UserData),
            (PollEventFlags)nativeEvent.Events, fd);
    }

    private static IntPtr SlotToUserData(nuint slot)
    {
        return unchecked((IntPtr)slot);
    }

    private static nuint UserDataToSlot(IntPtr userData)
    {
        return unchecked((nuint)userData);
    }

    private static IntPtr CreateHandle()
    {
        var missing = GetMissingExports();
        if (missing.Count > 0)
            throw new ZlinkConfigException(ConfigResult.NotSupported,
                (int)ErrorCode.ENotSup);

        var handle = NativeMethods.zlink_poller_new();
        if (handle == IntPtr.Zero)
            throw ZlinkException.CreateConfigException(
                NativeMethods.GetLastPInvokeError());
        return handle;
    }
}
