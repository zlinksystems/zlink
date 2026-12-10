using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace Zlink.Framework.Locations.Postgresql;

internal static class PostgresqlStorageFormat
{
    internal const string AcquireLocksSql =
        "SELECT pg_advisory_xact_lock(number) FROM unnest(@p0::bigint[]) AS locks(number) ORDER BY number";
    internal const long MaxTime = 9_223_372_036_854;
    internal static readonly UTF8Encoding Utf8 = new(false, true);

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
