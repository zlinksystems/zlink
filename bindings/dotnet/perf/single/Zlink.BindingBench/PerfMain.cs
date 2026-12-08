try
{
    if (!PerfOptions.TryParseSingleArgs(args, out PerfOptions options))
    {
        Console.Error.WriteLine("Usage: Zlink.BindingBench <pattern> <transport> <size >= 29>");
        Console.Error.WriteLine(
            "PERF_SINGLE_BATCH overrides the default batch size (runner: --batch).");
        Console.Error.WriteLine(
            "Batch defaults and supported REQREP sizes: doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.");
        Console.Error.WriteLine("Each case prints its effective batch size in SOCKET_OPTIONS.");
        return 1;
    }

    if (!SinglePerfPatternRegistry.TryGet(options.Pattern, out IPerfPattern pattern))
    {
        Console.Error.WriteLine($"Unknown pattern: {options.Pattern}");
        return 1;
    }

    if (OperatingSystem.IsWindows()
        && options.Transport.Equals("ipc", StringComparison.OrdinalIgnoreCase))
    {
        Console.WriteLine($"SKIP,dotnet,{options.Pattern},ipc,ipc is unavailable on Windows");
        return 0;
    }

    return pattern.RunSingle(options);
}
catch (Exception ex)
{
    Console.Error.WriteLine(ex);
    return 2;
}
