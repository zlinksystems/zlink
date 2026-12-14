// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

public sealed partial class Message
{
    internal sealed unsafe class StorageOwner
    {
        private const int Invalid = -2;
        internal const int UnknownSize = -1;

        [ThreadStatic] private static StorageOwner[]? t_storagePool;

        [ThreadStatic] private static int t_storagePoolCount;

        [ThreadStatic] private static long t_creationCount;

        [ThreadStatic] private static object? t_threadIdentity;

        private readonly object _rentThread;

        // Inline payloads reside in the header. Its address must stay stable
        // throughout the lifetime of each frame and any views into it.
        private ZlinkMsg* _header;

        internal int KnownSize = Invalid;

        internal bool IsValid => KnownSize != Invalid;

        internal bool HasHeader => _header != null;

        internal static long CreationCount => t_creationCount;

        internal ref ZlinkMsg Header
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get => ref *_header;
        }

        private StorageOwner()
        {
            _rentThread = t_threadIdentity ??= new object();
            _header = (ZlinkMsg*)NativeMemory.AlignedAlloc(
                (nuint)sizeof(ZlinkMsg), (nuint)IntPtr.Size);
            *_header = default;
            t_creationCount++;
        }

        ~StorageOwner()
        {
            Close();
            FreeHeader();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static StorageOwner Rent()
        {
            var count = t_storagePoolCount;
            if (count == 0)
                return new StorageOwner();

            var pool = t_storagePool!;
            var storage = pool[--count];
            pool[count] = null!;
            t_storagePoolCount = count;
            return storage;
        }

        internal void Return()
        {
            Close();
            var count = t_storagePoolCount;
            if (count < PoolCapacity && ReferenceEquals(_rentThread, t_threadIdentity))
            {
                var pool = t_storagePool ??= new StorageOwner[PoolCapacity];
                pool[count] = this;
                t_storagePoolCount = count + 1;
                return;
            }

            FreeHeader();
            GC.SuppressFinalize(this);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Adopt(ref ZlinkMsg source)
        {
            Header = source;
            KnownSize = UnknownSize;
            source = default;
        }

        internal void Close()
        {
            if (!IsValid)
                return;

            NativeMethods.zlink_msg_close(ref Header);
            Invalidate();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Invalidate()
        {
            Header = default;
            KnownSize = Invalid;
        }

        private void FreeHeader()
        {
            NativeMemory.AlignedFree(_header);
            _header = null;
        }
    }
}
