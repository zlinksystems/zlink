using Xunit;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Postgresql.Tests;

public abstract class PostgresqlTestBase : IAsyncLifetime
{
    private PostgresqlTestDatabase? _database;

    protected PostgresqlTestDatabase Database =>
        _database
        ?? throw new InvalidOperationException(
            PostgresqlTestDatabase.ConfiguredConnection is null
                ? PostgresqlTestDatabase.MissingConnection
                : "The PostgreSQL test database is not initialized."
        );

    // Each call returns new options for this test's schema and namespace; tests mutate them freely.
    protected Zlink.Framework.Locations.Postgresql.ZLinkPostgresqlLocationOptions Options() =>
        Database.Options();

    public virtual async Task InitializeAsync()
    {
        if (PostgresqlTestDatabase.ConfiguredConnection is { } connectionString)
            _database = await PostgresqlTestDatabase.CreateAsync(connectionString);
    }

    public virtual async Task DisposeAsync()
    {
        if (_database is not null)
            await _database.DisposeAsync();
    }
}

internal sealed class PostgresqlFactAttribute : SkippableFactAttribute
{
    public PostgresqlFactAttribute() => Skip = PostgresqlTestDatabase.SkipReason;
}

internal sealed class PostgresqlTheoryAttribute : SkippableTheoryAttribute
{
    public PostgresqlTheoryAttribute() => Skip = PostgresqlTestDatabase.SkipReason;
}
