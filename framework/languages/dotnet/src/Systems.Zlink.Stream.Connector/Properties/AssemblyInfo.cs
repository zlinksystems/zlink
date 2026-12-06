using System.Runtime.CompilerServices;

[assembly: InternalsVisibleTo("Systems.Zlink.Stream.Connector.Tests")]
[assembly: InternalsVisibleTo("Zlink.Framework")]
[assembly: InternalsVisibleTo("Zlink.Framework.UnitTests")]
#if ZLINK_DOTNET_LADDER_L2P
[assembly: InternalsVisibleTo("WithGrpcBench.Client")]
#endif
