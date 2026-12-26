using Xunit;
using Xunit.Abstractions;
using Zlink.Framework.Locations.Etcd;
using Zlink.Framework.Tests;

namespace Zlink.Framework.ContractTests.Locations;

public sealed class EtcdCreationContentionContracts(ITestOutputHelper output)
{
    [SkippableTheory]
    [InlineData("unlimited")]
    [InlineData("at-limit")]
    public Task DifferentActorIdsCreateWithTwoWritesAndNoConflicts(string caseId) =>
        EtcdTestNamespace.RunAsync(
            async (ns, addresses, _) =>
            {
                await using var store = new ZLinkEtcdLocationStore(options =>
                {
                    options.Namespace = ns;
                    foreach (var address in addresses)
                        options.Endpoints.Add(address);
                });
                await LocationCreationContentionContract.VerifyAsync(store, caseId, output);
            }
        );
}
