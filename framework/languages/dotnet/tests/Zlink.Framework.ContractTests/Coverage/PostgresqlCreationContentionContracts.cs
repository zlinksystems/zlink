using Xunit;
using Xunit.Abstractions;
using Zlink.Framework.Locations.Postgresql;
using Zlink.Framework.Tests;

namespace Zlink.Framework.ContractTests.Coverage;

public sealed class PostgresqlCreationContentionContracts(ITestOutputHelper output)
{
    [SkippableTheory]
    [InlineData("unlimited")]
    [InlineData("at-limit")]
    public async Task DifferentActorIdsCreateWithOneAtomicProvider(string caseId)
    {
        var skipReason = PostgresqlTestDatabase.SkipReason;
        Skip.If(skipReason is not null, skipReason ?? string.Empty);
        await using var database = await PostgresqlTestDatabase.CreateAsync();
        await using var store = new ZLinkPostgresqlLocationStore(database.Options());
        await LocationCreationContentionContract.VerifyAsync(store, caseId, output);
    }
}
