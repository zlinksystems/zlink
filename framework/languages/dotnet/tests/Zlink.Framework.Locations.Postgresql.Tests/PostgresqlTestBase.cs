using Xunit;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Postgresql.Tests;

public abstract class PostgresqlTestBase : IAsyncLifetime
{
    private PostgresqlTestDatabase? _database;

    protected virtual string? ConnectionString =>
        Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_CONNECTION_STRING");

    protected PostgresqlTestDatabase Database =>
        _database
        ?? throw new InvalidOperationException("The PostgreSQL test database is not initialized.");

    // Each call returns new options for this test's schema and namespace; tests mutate them freely.
    protected Zlink.Framework.Locations.Postgresql.ZLinkPostgresqlLocationOptions Options() =>
        Database.Options();

    public virtual async Task InitializeAsync()
    {
        if (ConnectionString is { Length: > 0 } connectionString)
            _database = await PostgresqlTestDatabase.CreateAsync(connectionString);
    }

    public virtual async Task DisposeAsync()
    {
        if (_database is not null)
            await _database.DisposeAsync();
    }
}
