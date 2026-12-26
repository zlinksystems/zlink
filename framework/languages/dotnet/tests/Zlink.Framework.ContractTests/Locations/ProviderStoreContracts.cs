using Zlink.Framework.ContractTests.Support;
using Zlink.Framework.LocationProvider;

namespace Zlink.Framework.ContractTests.Locations;

public sealed class ProviderStoreContracts
{
    [Fact]
    [ContractExample(typeof(IZLinkLocationStore))]
    public void Location_provider_exposes_only_opaque_store_operations()
    {
        Assert.Equal(
            new[] { "ReadAsync", "ScanAsync", "WriteAsync" },
            typeof(IZLinkLocationStore)
                .GetMethods()
                .Select(static method => method.Name)
                .Order(StringComparer.Ordinal)
                .ToArray()
        );

        var providerAssembly = typeof(IZLinkLocationStore).Assembly;
        Assert.DoesNotContain(
            providerAssembly.GetExportedTypes(),
            static type =>
                type.Name.Contains("Authority", StringComparison.Ordinal)
                || type.Name.Contains("Lease", StringComparison.Ordinal)
                || type.Name.Contains("Aggregate", StringComparison.Ordinal)
                || type.Name.Contains("Capacity", StringComparison.Ordinal)
        );
    }
}
