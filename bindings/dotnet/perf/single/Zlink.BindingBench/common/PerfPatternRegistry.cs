using System.Collections.Generic;

internal static class SinglePerfPatternRegistry
{
    private static readonly PerfPatternRegistry Registry = new(
        new IPerfPattern[]
        {
            new SinglePerfPattern("PAIR", PerfPair.RunPair),
            new SinglePerfPattern("PUBSUB", PerfPubSub.RunPubSub),
            new SinglePerfPattern("DEALER_DEALER", PerfDealerDealer.RunDealerDealer),
            new SinglePerfPattern("DEALER_ROUTER", PerfDealerRouter.RunDealerRouter),
            new SinglePerfPattern("DEALER_ROUTER_REQREP", PerfReqRep.RunDealerRouter),
            new SinglePerfPattern("ROUTER_ROUTER", PerfRouterRouter.RunRouterRouter),
            new SinglePerfPattern("ROUTER_ROUTER_REQREP", PerfReqRep.RunRouterRouter),
        });

    internal static bool TryGet(string pattern, out IPerfPattern perfPattern)
    {
        return Registry.TryGet(pattern, out perfPattern);
    }

    private sealed class SinglePerfPattern : IPerfPattern
    {
        private readonly System.Func<PerfOptions, int> _runSingle;

        internal SinglePerfPattern(string name,
            System.Func<PerfOptions, int> runSingle)
        {
            Name = name;
            _runSingle = runSingle;
        }

        public string Name { get; }

        public int RunSingle(PerfOptions options)
        {
            return _runSingle(options);
        }

        // The shared IPerfPattern interface requires both multi entry points.
        public int RunMultiServer(PerfOptions options)
        {
            _ = options;
            return 1;
        }

        public int RunMultiClient(PerfOptions options)
        {
            _ = options;
            return 1;
        }
    }
}
