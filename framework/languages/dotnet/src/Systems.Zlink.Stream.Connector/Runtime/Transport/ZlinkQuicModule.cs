using System.Runtime.InteropServices;

namespace Systems.Zlink.Stream.Connector.Runtime.Transport;

internal static class ZlinkQuicModule
{
#if UNITY_IOS && !UNITY_EDITOR
    internal const string Library = "__Internal";
    internal static bool IsResident => true;
#else
    internal const string Library = "zlink_quic_client";
    private static readonly Lazy<bool> Resident = new(Pin);
    internal static bool IsResident => Resident.Value;

    private static bool Pin()
    {
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            return PinWindows();

        // Keep the loader reference for the process lifetime. A DNS worker can
        // still be running after its last client handle has been destroyed.
#if NET8_0_OR_GREATER
        return NativeLibrary.TryLoad(Library, typeof(ZlinkQuicModule).Assembly, null, out _);
#else
        const int now = 2;
        const int elfNodelete = 0x1000;
        const int macNodelete = 0x80;
        if (RuntimeInformation.IsOSPlatform(OSPlatform.OSX))
            return OpenMac("libzlink_quic_client.dylib", now | macNodelete) != IntPtr.Zero;
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Create("ANDROID")))
            return OpenAndroid("libzlink_quic_client.so", now | elfNodelete) != IntPtr.Zero;
        return RuntimeInformation.IsOSPlatform(OSPlatform.Linux)
            && OpenLinux("libzlink_quic_client.so", now | elfNodelete) != IntPtr.Zero;
#endif
    }

    private static bool PinWindows()
    {
#if NET8_0_OR_GREATER
        if (!NativeLibrary.TryLoad(Library, typeof(ZlinkQuicModule).Assembly, null, out var module))
            return false;
#else
        var module = LoadLibrary(Library + ".dll");
        if (module == IntPtr.Zero)
            return false;
#endif
        try
        {
            const uint pinFromAddress = 0x1 | 0x4;
            var create = GetProcAddress(module, "zlink_quic_client_create");
            return create != IntPtr.Zero && GetModuleHandleEx(pinFromAddress, create, out _);
        }
        finally
        {
            FreeLibrary(module);
        }
    }

    [DllImport("kernel32", EntryPoint = "GetProcAddress", ExactSpelling = true)]
    private static extern IntPtr GetProcAddress(IntPtr module, string name);

    [DllImport("kernel32", EntryPoint = "GetModuleHandleExW", ExactSpelling = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool GetModuleHandleEx(uint flags, IntPtr address, out IntPtr module);

    [DllImport("kernel32", ExactSpelling = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool FreeLibrary(IntPtr module);

#if !NET8_0_OR_GREATER
    [DllImport(
        "kernel32",
        EntryPoint = "LoadLibraryW",
        CharSet = CharSet.Unicode,
        ExactSpelling = true
    )]
    private static extern IntPtr LoadLibrary(string name);

    [DllImport("libdl.so.2", EntryPoint = "dlopen", CallingConvention = CallingConvention.Cdecl)]
    private static extern IntPtr OpenLinux(string name, int flags);

    [DllImport("libdl.so", EntryPoint = "dlopen", CallingConvention = CallingConvention.Cdecl)]
    private static extern IntPtr OpenAndroid(string name, int flags);

    [DllImport(
        "libSystem.B.dylib",
        EntryPoint = "dlopen",
        CallingConvention = CallingConvention.Cdecl
    )]
    private static extern IntPtr OpenMac(string name, int flags);
#endif
#endif
}
