using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

internal static class NativeIssuerTestLibrary
{
    private static IntPtr _reader;

    [ModuleInitializer]
    internal static void Initialize()
    {
        var directory = Environment.GetEnvironmentVariable("ZLINK_UDP_NATIVE_DIR");
        if (string.IsNullOrWhiteSpace(directory))
            return;

        var issuer = NativeLibrary.Load(PathFor(directory, "zlink_udp_issuer"));
        _reader = NativeLibrary.Load(PathFor(directory, "zlink_udp_test_reader"));
        NativeLibrary.SetDllImportResolver(
            typeof(ZLinkUdpConnectTokenIssuer).Assembly,
            (name, _, _) => name == "zlink_udp_issuer" ? issuer : IntPtr.Zero
        );
    }

    internal static string RequiredDirectory()
    {
        var directory = Environment.GetEnvironmentVariable("ZLINK_UDP_NATIVE_DIR");
        Assert.True(
            !string.IsNullOrWhiteSpace(directory),
            "Set ZLINK_UDP_NATIVE_DIR to the directory containing the native UDP issuer and test reader."
        );
        return directory!;
    }

    internal static IntPtr ReaderExport(string name) => NativeLibrary.GetExport(_reader, name);

    private static string PathFor(string directory, string name)
    {
        var extension =
            OperatingSystem.IsWindows() ? ".dll"
            : OperatingSystem.IsMacOS() ? ".dylib"
            : ".so";
        var prefix = OperatingSystem.IsWindows() ? "" : "lib";
        var path = Path.GetFullPath(Path.Combine(directory, $"{prefix}{name}{extension}"));
        Assert.True(File.Exists(path), $"The native UDP library is required at {path}.");
        return path;
    }
}
