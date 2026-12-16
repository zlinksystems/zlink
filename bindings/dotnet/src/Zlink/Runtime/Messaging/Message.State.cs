// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

public sealed unsafe partial class Message
{
    private const int PoolCapacity = 256;

    [ThreadStatic] private static NativeStorage[]? t_pool;

    [ThreadStatic] private static int t_poolCount;

    private int _knownSize = -1;
    private NativeStorage? _storage = RentStorage();
    private bool _held;

    internal Message(bool init)
    {
        if (init)
            Init();
    }

    // The header cannot move because Core uses it to store small payloads.
    // Its finalizer is registered once, when the storage enters service.
    private sealed class NativeStorage
    {
        internal ZlinkMsg* Header = (ZlinkMsg*)NativeMemory.AlignedAlloc(
            (nuint)sizeof(ZlinkMsg), (nuint)IntPtr.Size);
        internal bool IsValid;

        internal NativeStorage() => *Header = default;

        ~NativeStorage() => Release();

        internal void Release()
        {
            if (Header == null)
                return;
            if (IsValid)
                NativeMethods.zlink_msg_close(ref *Header);
            NativeMemory.AlignedFree(Header);
            Header = null;
        }
    }

    private ref ZlinkMsg NativeMsg
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            var msg = _storage is { } storage ? storage.Header : null;
            if (msg == null)
                throw new ObjectDisposedException(nameof(Message));
            return ref *msg;
        }
    }
}
