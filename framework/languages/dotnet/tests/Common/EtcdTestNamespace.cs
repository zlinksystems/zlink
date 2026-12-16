using System.Diagnostics;
using System.Text.Json;
using Xunit;

namespace Zlink.Framework.Tests;

internal static class EtcdTestNamespace
{
    internal static async Task RunAsync(Func<string, string[], Process, Task> verify)
    {
        var endpoints = Environment.GetEnvironmentVariable("ZLINK_ETCD_ENDPOINTS");
        Skip.If(
            string.IsNullOrWhiteSpace(endpoints),
            "Set ZLINK_ETCD_ENDPOINTS to comma-separated endpoints of the scripts/etcd cluster."
        );
        var root = FindRoot();
        var ns = "dotnet-" + Guid.NewGuid().ToString("N");
        var directory = Directory.CreateTempSubdirectory("zlink-etcd-").FullName;
        var config = Path.Combine(directory, "admin.json");
        var addresses = endpoints!.Split(
            ',',
            StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries
        );
        await File.WriteAllTextAsync(
            config,
            JsonSerializer.Serialize(new { endpoints = addresses, @namespace = ns })
        );
        Process? admin = null;
        try
        {
            using (var init = StartAdmin(root, "init", config))
            {
                await init.WaitForExitAsync();
                Assert.True(
                    init.ExitCode == 0,
                    "Node admin init failed: " + await init.StandardError.ReadToEndAsync()
                );
            }
            admin = StartAdmin(root, "run", config);
            await verify(ns, addresses, admin);
        }
        finally
        {
            if (admin is not null)
            {
                if (!admin.HasExited)
                {
                    admin.Kill(entireProcessTree: true);
                    await admin.WaitForExitAsync();
                }
                admin.Dispose();
            }
            Directory.Delete(directory, recursive: true);
        }
    }

    private static Process StartAdmin(string root, string command, string config)
    {
        var start = new ProcessStartInfo("node")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardError = true,
            RedirectStandardOutput = true,
        };
        start.ArgumentList.Add(
            Path.Combine(
                root,
                "framework/languages/node/packages/framework-locations-etcd/dist/admin.js"
            )
        );
        start.ArgumentList.Add(command);
        start.ArgumentList.Add("--config");
        start.ArgumentList.Add(config);
        return Process.Start(start)
            ?? throw new IOException("Could not start the Node Store admin process.");
    }

    private static string FindRoot()
    {
        for (
            var directory = new DirectoryInfo(AppContext.BaseDirectory);
            directory is not null;
            directory = directory.Parent
        )
            if (File.Exists(Path.Combine(directory.FullName, "scripts/etcd/etcd-cluster.mjs")))
                return directory.FullName;
        throw new DirectoryNotFoundException("Repository root not found.");
    }
}
