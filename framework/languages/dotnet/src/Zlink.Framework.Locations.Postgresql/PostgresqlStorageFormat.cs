using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Npgsql;

namespace Zlink.Framework.Locations.Postgresql;

internal static class PostgresqlStorageFormat
{
    internal const string DefaultSchema = "zlink";
    internal const int DefaultOperationTimeoutMs = 5000;
    internal const string PrimaryPredicate =
        "NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'";
    internal const string AcquireLocksSql =
        "SELECT pg_advisory_xact_lock(number) FROM unnest(@p0::bigint[]) AS locks(number) ORDER BY number";
    internal const long MaxTime = Zlink
        .Framework
        .Internal
        .ZLinkLocationStoreLimits
        .MaximumUnixTimeMilliseconds;
    internal static readonly UTF8Encoding Utf8 = new(false, true);

    internal static NpgsqlConnectionStringBuilder ValidateOptions(
        string connectionString,
        string schema,
        string locationNamespace,
        TimeSpan operationTimeout
    )
    {
        if (
            string.IsNullOrWhiteSpace(connectionString)
            || string.IsNullOrEmpty(schema)
            || schema.Contains('\0')
            || string.IsNullOrEmpty(locationNamespace)
            || locationNamespace.Contains('\0')
            || Utf8.GetByteCount(locationNamespace) > 64
            || operationTimeout <= TimeSpan.Zero
        )
            throw new ArgumentException("Invalid PostgreSQL Store options.");
        _ = Utf8.GetByteCount(schema);
        // Npgsql also uses the connection setting for its internal COMMIT command.
        return new NpgsqlConnectionStringBuilder(connectionString) { CommandTimeout = 0 };
    }

    internal static NpgsqlCommand Command(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string sql,
        params object[] values
    )
    {
        var command = new NpgsqlCommand(sql, connection, transaction);
        for (var i = 0; i < values.Length; i++)
            command.Parameters.AddWithValue("p" + i, values[i]);
        return command;
    }

    internal static async Task<bool> IsWritablePrimary(
        NpgsqlConnection connection,
        CancellationToken token
    )
    {
        await using var command = Command(connection, null, "SELECT " + PrimaryPredicate);
        return await command.ExecuteScalarAsync(token) is true;
    }

    internal static long[] OrderedUniqueLocks(IEnumerable<long> numbers) =>
        numbers.Distinct().Order().ToArray();

    internal static long LockNumber(string locationNamespace, byte[] key)
    {
        var prefix = Utf8.GetBytes(locationNamespace);
        var input = new byte[prefix.Length + 1 + key.Length];
        prefix.CopyTo(input, 0);
        key.CopyTo(input, prefix.Length + 1);
        return BinaryPrimitives.ReadInt64BigEndian(SHA256.HashData(input));
    }
}

internal readonly struct PostgresqlTables(string schema)
{
    internal string Schema { get; } = "\"" + schema.Replace("\"", "\"\"") + "\"";
    internal string Clock => Schema + ".zlink_store_clock";
    internal string Records => Schema + ".zlink_location_record";
    internal string Blobs => Schema + ".zlink_relocation_blob";
    internal string Versions => Schema + ".zlink_location_version";
}
