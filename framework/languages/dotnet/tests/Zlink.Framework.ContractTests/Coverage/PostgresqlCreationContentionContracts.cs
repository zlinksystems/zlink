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
        var connection = Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_CONNECTION_STRING");
        Skip.If(connection is null, "PostgreSQL test connection is not configured.");
        await using var database = await PostgresqlTestDatabase.CreateAsync(connection);
        await using var store = new ZLinkPostgresqlLocationStore(database.Options());
        await LocationCreationContentionContract.VerifyAsync(store, caseId, output);
    }
}
