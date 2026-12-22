using System.Diagnostics;
using Systems.Zlink;

using (var context = Zlink.CreateContext())
using (context.CreatePairSocket())
{
}

// run_publish_tests.sh checks that this path is inside the published app.
using var process = Process.GetCurrentProcess();
Console.WriteLine(process.Modules.Cast<ProcessModule>()
    .Select(module => module.FileName)
    .First(path => Path.GetFileName(path) == "zlink.dll"
                   || Path.GetFileName(path).StartsWith("libzlink.so",
                       StringComparison.Ordinal)));
