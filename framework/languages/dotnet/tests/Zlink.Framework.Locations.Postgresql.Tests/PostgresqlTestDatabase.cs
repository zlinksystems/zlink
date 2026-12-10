using System.Diagnostics;
using System.Text.Json;
using Npgsql;
using Xunit;

namespace Zlink.Framework.Locations.Postgresql.Tests;

public sealed class PostgresqlTestDatabase : IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly string _directoryPath;
    private readonly HashSet<string> _schemas = [];

    public string Schema { get; } = "test_" + Guid.NewGuid().ToString("N");
    public string Namespace { get; } = "ns_" + Guid.NewGuid().ToString("N");
    public string ConnectionString => _connectionString;
    public string DirectoryPath => _directoryPath;
    public string ConfigPath => Path.Combine(_directoryPath, "config.json");

    private PostgresqlTestDatabase(string connectionString)
    {
        _connectionString = connectionString;
        _schemas.Add(Schema);
        _directoryPath = Path.Combine(
            Path.GetTempPath(),
            "zlink-postgresql-test-" + Guid.NewGuid().ToString("N")
        );
        Directory.CreateDirectory(_directoryPath);
    }

    public static async Task<PostgresqlTestDatabase> CreateAsync(
        string? connectionString = null,
        bool initialize = true
    )
    {
        connectionString ??= Environment.GetEnvironmentVariable(
            "ZLINK_POSTGRESQL_CONNECTION_STRING"
        );
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new InvalidOperationException("ZLINK_POSTGRESQL_CONNECTION_STRING is required.");

        var database = new PostgresqlTestDatabase(connectionString);
        if (initialize)
        {
            await database.WriteConfigAsync();
            var result = await database.RunAsync("init");
            if (result.ExitCode != 0)
            {
                await database.DisposeAsync();
                throw new InvalidOperationException(
                    $"PostgreSQL admin init failed with exit code {result.ExitCode}: {result.StandardError}"
                );
            }
        }
        return database;
    }

    public Zlink.Framework.Locations.Postgresql.ZLinkPostgresqlLocationOptions Options() =>
        new()
        {
            ConnectionString = _connectionString,
            Schema = Schema,
            Namespace = Namespace,
            OperationTimeout = TimeSpan.FromSeconds(20),
        };

    public async Task WriteConfigAsync(string? connectionString = null)
    {
        await File.WriteAllTextAsync(
            ConfigPath,
            JsonSerializer.Serialize(
                new
                {
                    connectionString = connectionString ?? _connectionString,
                    schema = Schema,
                    @namespace = Namespace,
                    operationTimeout = 5000,
                }
            )
        );
    }

    public async Task InitializeSchemaAsync(string schema, string nameSpace)
    {
        _schemas.Add(schema);
        await File.WriteAllTextAsync(
            ConfigPath,
            JsonSerializer.Serialize(
                new
                {
                    connectionString = _connectionString,
                    schema,
                    @namespace = nameSpace,
                    operationTimeout = 5000,
                }
            )
        );
        var result = await RunAsync("init");
        if (result.ExitCode != 0)
            throw new InvalidOperationException(
                $"PostgreSQL admin init failed with exit code {result.ExitCode}: {result.StandardError}"
            );
    }

    public async Task<AdminProcessResult> RunAsync(
        string command,
        string? configPath = null,
        string configFlag = "--config",
        CancellationToken cancellationToken = default
    )
    {
        await using var admin = StartProcess(command, configPath, configFlag);
        var process = admin.Child;
        var stdout = process.StandardOutput.ReadToEndAsync(cancellationToken);
        var stderr = process.StandardError.ReadToEndAsync(cancellationToken);
        await process.WaitForExitAsync(cancellationToken);
        return new(process.ExitCode, await stdout, await stderr);
    }

    internal PostgresqlAdminProcess StartProcess(
        string command,
        string? configPath = null,
        string configFlag = "--config"
    )
    {
        var start = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        start.ArgumentList.Add(AdminToolPath);
        start.ArgumentList.Add(command);
        start.ArgumentList.Add(configFlag);
        start.ArgumentList.Add(configPath ?? ConfigPath);
        var process =
            Process.Start(start)
            ?? throw new InvalidOperationException("Could not start PostgreSQL admin tool.");
        return new(process);
    }

    internal PostgresqlAdminProcess StartClockProcess() => StartProcess("run");

    private static string AdminToolPath =>
        Path.Combine(
            AppContext.BaseDirectory,
            "admin-tool",
            "Zlink.Framework.Locations.Postgresql.Admin.dll"
        );

    public async ValueTask DisposeAsync()
    {
        try
        {
            await using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync();
            foreach (var schema in _schemas)
            {
                await using var drop = new NpgsqlCommand(
                    $"DROP SCHEMA IF EXISTS \"{schema}\" CASCADE",
                    connection
                );
                await drop.ExecuteNonQueryAsync();
            }
        }
        finally
        {
            if (Directory.Exists(_directoryPath))
                Directory.Delete(_directoryPath, recursive: true);
        }
    }

    public sealed record AdminProcessResult(
        int ExitCode,
        string StandardOutput,
        string StandardError
    );
}

internal sealed class PostgresqlAdminProcess(Process process) : IAsyncDisposable
{
    internal static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(8);

    internal Process Child => process;

    internal async Task StopAsync(string signal)
    {
        using var sender =
            Process.Start(
                new ProcessStartInfo("kill")
                {
                    ArgumentList = { "-" + signal, process.Id.ToString() },
                    UseShellExecute = false,
                }
            ) ?? throw new InvalidOperationException("Could not stop PostgreSQL admin tool.");
        await sender.WaitForExitAsync().WaitAsync(WaitTimeout);
        Assert.Equal(0, sender.ExitCode);
        await process.WaitForExitAsync().WaitAsync(WaitTimeout);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (!process.HasExited && !OperatingSystem.IsWindows())
                await StopAsync("INT");
        }
        finally
        {
            using (process)
            {
                if (!process.HasExited)
                {
                    process.Kill();
                    await process.WaitForExitAsync().WaitAsync(WaitTimeout);
                }
            }
        }
    }
}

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
