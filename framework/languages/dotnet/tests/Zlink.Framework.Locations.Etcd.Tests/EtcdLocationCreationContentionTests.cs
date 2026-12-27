using Xunit.Abstractions;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Etcd.Tests;

[Collection(EtcdRuntimeTestCollection.Name)]
public sealed class EtcdLocationCreationContentionTests(
    EtcdRuntimeTestFixture fixture,
    ITestOutputHelper output
)
{
    [SkippableTheory]
    [InlineData("unlimited")]
    [InlineData("at-limit")]
    public async Task DifferentActorIdsCreateWithTwoWritesAndNoConflicts(string caseId)
    {
        Skip.IfNot(fixture.Available, fixture.SkipReason);
        await using var store = fixture.CreateStore();
        await LocationCreationContentionContract.VerifyAsync(store, caseId, output);
    }
}
