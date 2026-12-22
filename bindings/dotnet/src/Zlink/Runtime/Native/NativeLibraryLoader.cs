using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Systems.Zlink.Runtime.Native;

internal static class NativeLibraryLoader
{
    private const string LinuxUnversionedName = "libzlink.so";
    private const string LinuxSoname = "libzlink.so.0";

    private static readonly object Sync = new();
    private static IntPtr _handle = IntPtr.Zero;
    private static bool _resolverInstalled;
    private static bool _exportsValidated;

#pragma warning disable CA2255
    [ModuleInitializer]
#pragma warning restore CA2255
    internal static void Initialize()
    {
        EnsureResolverInstalled();
    }

    internal static void EnsureLoaded()
    {
        EnsureResolverInstalled();
        if (Volatile.Read(ref _handle) != IntPtr.Zero)
            return;

        lock (Sync)
        {
            if (_handle != IntPtr.Zero)
                return;

            if (TryLoadConfiguredPath(out _handle))
            {
                ValidateRequiredExports();
                return;
            }

            if (TryLoadPackagedCandidates(out _handle))
            {
                ValidateRequiredExports();
                return;
            }

            throw new DllNotFoundException(
                "The packaged Core 1.32.0 runtime was not found. Set ZLINK_LIBRARY_PATH only when testing an approved Core 1.32.0 runtime directly.");
        }
    }

    private static void EnsureResolverInstalled()
    {
        if (Volatile.Read(ref _resolverInstalled))
            return;

        lock (Sync)
        {
            if (_resolverInstalled)
                return;
            NativeLibrary.SetDllImportResolver(typeof(NativeLibraryLoader).Assembly,
                Resolve);
            Volatile.Write(ref _resolverInstalled, true);
        }
    }

    private static IntPtr Resolve(string libraryName, Assembly assembly,
        DllImportSearchPath? searchPath)
    {
        if (!string.Equals(libraryName, "zlink", StringComparison.Ordinal)
            && !string.Equals(libraryName, "libzlink", StringComparison.Ordinal))
            return IntPtr.Zero;
        EnsureLoaded();
        return _handle;
    }

    private static bool TryLoadConfiguredPath(out IntPtr handle)
    {
        handle = IntPtr.Zero;
        var path = Environment.GetEnvironmentVariable("ZLINK_LIBRARY_PATH");
        if (string.IsNullOrWhiteSpace(path))
            return false;
        return TryLoad(path, out handle);
    }

    private static bool TryLoadPackagedCandidates(out IntPtr handle)
    {
        handle = IntPtr.Zero;
        foreach (var candidate in GetCandidates())
        {
            if (!File.Exists(candidate))
                continue;
            if (TryLoad(candidate, out handle))
                return true;
        }

        return false;
    }

    internal static bool HasExport(string symbol)
    {
        if (string.IsNullOrWhiteSpace(symbol))
            throw new ArgumentException("Symbol name is required.",
                nameof(symbol));

        EnsureLoaded();
        return HasLoadedExport(symbol);
    }

    internal static List<string> GetMissingExports(IEnumerable<string> symbols)
    {
        var missing = new List<string>();
        foreach (var symbol in symbols)
            if (!HasExport(symbol))
                missing.Add(symbol);
        return missing;
    }

    internal static List<string> GetMissingExports(ReadOnlySpan<string> symbols)
    {
        var missing = new List<string>();
        foreach (var symbol in symbols)
            if (!HasExport(symbol))
                missing.Add(symbol);
        return missing;
    }

    private static bool HasLoadedExport(string symbol)
    {
        return _handle != IntPtr.Zero
               && NativeLibrary.TryGetExport(_handle, symbol, out _);
    }

    private static void ValidateRequiredExports()
    {
        if (_exportsValidated || _handle == IntPtr.Zero)
            return;

        foreach (var export in NativeMethods.RequiredExports)
        {
            if (NativeLibrary.TryGetExport(_handle, export, out _))
                continue;

            throw new DllNotFoundException(
                $"Loaded zlink library is missing required export '{export}'.");
        }

        _exportsValidated = true;
    }

    private static bool TryLoad(string nameOrPath, out IntPtr handle)
    {
        try
        {
            handle = NativeLibrary.Load(nameOrPath);
            return true;
        }
        catch
        {
            handle = IntPtr.Zero;
            return false;
        }
    }

    private static IEnumerable<string> GetCandidates()
    {
        // Publishing without a RID keeps the package's runtimes folder;
        // publishing with a RID puts the same files next to the executable.
        var baseDirs = GetBaseDirs().ToArray();
        var packageDir = Path.Combine("runtimes", GetRid(), "native");
        return from dir in baseDirs
                .Select(baseDir => Path.Combine(baseDir, packageDir))
                .Concat(baseDirs)
            from libName in GetLibNames()
            select Path.Combine(dir, libName);
    }

    private static IEnumerable<string> GetBaseDirs()
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var appBase = AppContext.BaseDirectory;
        if (!string.IsNullOrEmpty(appBase) && seen.Add(appBase))
            yield return appBase;

        var assemblyBase =
            Path.GetDirectoryName(typeof(NativeLibraryLoader).Assembly.Location);
        if (!string.IsNullOrEmpty(assemblyBase) && seen.Add(assemblyBase))
            yield return assemblyBase;

        var entryBase = Path.GetDirectoryName(Assembly.GetEntryAssembly()?.Location);
        if (!string.IsNullOrEmpty(entryBase) && seen.Add(entryBase))
            yield return entryBase;

        // A single-file app may extract its native files to a folder that only
        // the runtime knows.
        var nativeDirs = AppContext.GetData("NATIVE_DLL_SEARCH_DIRECTORIES") as string;
        foreach (var nativeDir in (nativeDirs ?? "").Split(Path.PathSeparator,
                     StringSplitOptions.RemoveEmptyEntries))
            if (seen.Add(nativeDir))
                yield return nativeDir;
    }

    private static string GetRid()
    {
        var arch = RuntimeInformation.ProcessArchitecture switch
        {
            Architecture.Arm64 => "arm64",
            Architecture.X64 => "x64",
            Architecture.X86 => "x86",
            _ => RuntimeInformation.ProcessArchitecture.ToString().ToLowerInvariant()
        };
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            return $"win-{arch}";
        if (RuntimeInformation.IsOSPlatform(OSPlatform.OSX))
            return $"osx-{arch}";
        return $"linux-{arch}";
    }

    private static string[] GetLibNames()
    {
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            return new[] { "zlink.dll" };
        if (RuntimeInformation.IsOSPlatform(OSPlatform.OSX))
            return new[] { "libzlink.dylib" };
        return new[] { LinuxUnversionedName, LinuxSoname };
    }
}
