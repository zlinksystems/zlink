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
        await using var store = new ZLinkPostgresqlLocationStore(new ZLinkPostgresqlLocationOptions
        {
            ConnectionString = connection,
            Namespace = "p6841i-creation-" + caseId,
            OperationTimeout = TimeSpan.FromSeconds(20)
        });
        await LocationCreationContentionContract.VerifyAsync(store, caseId, output);
    }
}
