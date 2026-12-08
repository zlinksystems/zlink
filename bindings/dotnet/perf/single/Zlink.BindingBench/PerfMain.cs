try
{
    if (!PerfOptions.TryParseSingleArgs(args, out PerfOptions options))
    {
        Console.Error.WriteLine("Usage: Zlink.BindingBench <pattern> <transport> <size >= 29>");
        Console.Error.WriteLine(
            "PERF_SINGLE_BATCH overrides the default batch size (runner: --batch).");
        Console.Error.WriteLine(
            "REQREP default batch (size in bytes): 64/256/1024=1024, 4096=466, 16384=7, 65536=1.");
        Console.Error.WriteLine("Each case prints its effective batch size in SOCKET_OPTIONS.");
        return 1;
    }

    if (!SinglePerfPatternRegistry.TryGet(options.Pattern, out IPerfPattern pattern))
    {
        Console.Error.WriteLine($"Unknown pattern: {options.Pattern}");
        return 1;
    }

    return pattern.RunSingle(options);
}
catch (Exception ex)
{
    Console.Error.WriteLine(ex);
    return 2;
}
