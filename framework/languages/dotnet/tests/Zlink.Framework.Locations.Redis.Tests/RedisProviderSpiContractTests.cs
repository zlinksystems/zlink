extern alias redisprovider;

global using static redisprovider::Zlink.Framework.Internal.ZLinkLocationStoreLimits;

using System.Reflection;
using System.Text;
using StackExchange.Redis;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Redis.Tests;

[Collection(RedisTestCollection.Name)]
public sealed class RedisProviderSpiContractTests(RedisTestFixture fixture)
{
    [SkippableFact]
    public async Task LocationSpi()
    {
        Skip.IfNot(fixture.RedisAvailable, fixture.SkipReason);
        await using var store = fixture.CreateStore();
        await ProviderSpiContract.LocationAsync(store);
    }

    [SkippableFact]
    public async Task RelocationSpi()
    {
        Skip.IfNot(fixture.RedisAvailable, fixture.SkipReason);
        await using var store = fixture.CreateRelocationStore();
        await ProviderSpiContract.RelocationAsync(store);
    }

    public static TheoryData<string> LocationCases => new(ProviderSpiContract.LocationCases.Keys);
    public static TheoryData<string> RelocationCases =>
        new(ProviderSpiContract.RelocationCases.Keys);

    [SkippableTheory]
    [MemberData(nameof(LocationCases))]
    public Task LocationSpiCase(string id) =>
        RunLocation(id, test => ProviderSpiContract.LocationCases[id](test));

    [SkippableFact]
    public Task LocationCloseDrainsAtDeadline() =>
        RunLocation(ProviderSpiContract.CloseDrainsCase, ProviderSpiContract.CloseDrainsAtDeadline);

    internal Task RunLocation(string id, Func<ProviderSpiContract.LocationCase, Task> test) =>
        Run(
            id,
            location: true,
            async (direct, proxied, prefix, proxy) =>
            {
                long? fixedNow =
                    id == "spi.retention-upper-bound"
                        ? await fixture.ReadClockMillisecondsAsync()
                        : null;
                await using var observer = Create(direct);
                await using var store = Create(proxied);
                await test(new(store, observer, AdvanceClock, proxy));

                ZLinkRedisLocationStore Create(string endpoint)
                {
                    var options = new ZLinkRedisLocationOptions
                    {
                        ConnectionString = endpoint,
                        KeyPrefix = prefix,
                        OperationTimeout = ProviderSpiContract.OperationTimeout,
                    };
                    return fixedNow is { } now
                        ? new(options, _ => FixedClock(fixture.Database, now))
                        : new(options);
                }
            }
        );

    [SkippableTheory]
    [MemberData(nameof(RelocationCases))]
    public Task RelocationSpiCase(string id) =>
        RunRelocation(id, test => ProviderSpiContract.RelocationCases[id](test));

    [SkippableFact]
    public Task RelocationCloseDrainsAtDeadline() =>
        RunRelocation(
            ProviderSpiContract.CloseDrainsCase,
            ProviderSpiContract.CloseDrainsAtDeadline
        );

    private Task RunRelocation(string id, Func<ProviderSpiContract.RelocationCase, Task> test) =>
        Run(
            id,
            location: false,
            async (direct, proxied, prefix, proxy) =>
            {
                long? fixedNow =
                    id == "relocation.retention-upper-bound"
                        ? await fixture.ReadClockMillisecondsAsync()
                        : null;
                await using var observer = Create(direct);
                await using var store = Create(proxied);
                await test(new(store, observer, AdvanceClock, proxy));

                ZLinkRedisRelocationStore Create(string endpoint)
                {
                    var options = RelocationOptions(endpoint, prefix);
                    return fixedNow is { } now
                        ? new(options, _ => FixedClock(fixture.Database, now))
                        : new(options);
                }
            }
        );

    private async Task Run(
        string id,
        bool location,
        Func<string, string, string, ProviderResponseProxy?, Task> test
    )
    {
        Skip.IfNot(fixture.RedisAvailable, fixture.SkipReason);
        var configuration = ConfigurationOptions.Parse(fixture.ConnectionString);
        var endpoint = configuration.EndPoints.Single();
        var (host, port) = endpoint switch
        {
            System.Net.DnsEndPoint dns => (dns.Host, dns.Port),
            System.Net.IPEndPoint ip => (ip.Address.ToString(), ip.Port),
            _ => throw new ArgumentException("The contract requires a TCP endpoint."),
        };
        var prefix = $"{fixture.RunKeyPrefix}:{Guid.NewGuid():N}";
        // Location read uses a digest of the SPI key. Relocation sends the reference itself.
        var marker = location
            ? Encoding.UTF8.GetBytes(
                new ZLinkRedisLocationKeys(prefix)
                    .OpaqueRecordKey(ProviderResponseProxy.HeldReadKey)
                    .ToString()
            )
            : null;
        await using var proxy = ProviderSpiContract.NeedsProxy(id)
            ? new ProviderResponseProxy(host, port, readRequest: marker)
            : null;
        if (proxy is not null)
        {
            configuration.EndPoints.Clear();
            configuration.EndPoints.Add("127.0.0.1", proxy.Port);
        }
        try
        {
            await test(
                fixture.ConnectionString,
                configuration.ToString(includePassword: true),
                prefix,
                proxy
            );
        }
        finally
        {
            await fixture.DeleteKeysAsync(prefix);
        }
    }

    // Relocation SPI §3, 03-relocation-store-redis.ko.md:127.
    [SkippableTheory]
    [InlineData("read")]
    [InlineData("renew")]
    [InlineData("put")]
    public Task RelocationAtExpiry(string operation) =>
        Run(
            "relocation.renew-delete-expiry",
            location: false,
            async (direct, _, prefix, _) =>
            {
                var retention = TimeSpan.FromMinutes(2);
                var retentionMs = (long)retention.TotalMilliseconds;
                var seedExpiry = await fixture.ReadClockMillisecondsAsync() + retentionMs;
                var expiresAt = DateTimeOffset.FromUnixTimeMilliseconds(seedExpiry);
                const string reference = "at-expiry";
                var key = $"{prefix}:{{zlink-relocation-v1}}:blob:{reference}";
                // The key stays live at server TIME while the script observes the expiry millisecond.
                await fixture.Database.ExecuteAsync("SET", key, "old", "PXAT", seedExpiry);
                await using var store = new ZLinkRedisRelocationStore(
                    RelocationOptions(direct, prefix),
                    _ => FixedClock(fixture.Database, seedExpiry)
                );

                Assert.True(await fixture.Database.KeyExistsAsync(key));
                Assert.Equal(
                    seedExpiry,
                    (long)await fixture.Database.ExecuteAsync("PEXPIRETIME", key)
                );
                switch (operation)
                {
                    case "read":
                        var missing = Assert.IsType<ZLinkBlobReadResult.Missing>(
                            await store.ReadAsync(new(reference))
                        );
                        Assert.Equal(expiresAt, missing.StoreNow);
                        break;
                    case "renew":
                        var renewed = Assert.IsType<ZLinkBlobRenewResult.Missing>(
                            await store.RenewAsync(new(reference), retention)
                        );
                        Assert.Equal(expiresAt, renewed.StoreNow);
                        Assert.Equal(
                            seedExpiry,
                            (long)await fixture.Database.ExecuteAsync("PEXPIRETIME", key)
                        );
                        break;
                    case "put":
                        var payload = "new"u8.ToArray();
                        var stored = Assert.IsType<ZLinkBlobPutResult.Stored>(
                            await store.PutAsync(new(reference), payload, retention)
                        );
                        Assert.Equal(expiresAt, stored.StoreNow);
                        Assert.Equal(payload, (byte[]?)await fixture.Database.StringGetAsync(key));
                        var actualExpiry = (long)
                            await fixture.Database.ExecuteAsync("PEXPIRETIME", key);
                        Assert.Equal(seedExpiry + retentionMs, actualExpiry);
                        Assert.Equal(
                            DateTimeOffset.FromUnixTimeMilliseconds(actualExpiry),
                            stored.ExpiresAt
                        );
                        break;
                    default:
                        throw new ArgumentOutOfRangeException(nameof(operation));
                }
            }
        );

    private static ZLinkRedisRelocationOptions RelocationOptions(string endpoint, string prefix) =>
        new()
        {
            ConnectionString = endpoint,
            KeyPrefix = prefix,
            OperationTimeout = ProviderSpiContract.OperationTimeout,
        };

    private async Task AdvanceClock(DateTimeOffset expiresAt)
    {
        // Redis TIME and the test host can differ. Wait against Redis's target time.
        var remaining =
            expiresAt.ToUnixTimeMilliseconds() - await fixture.ReadClockMillisecondsAsync();
        if (remaining >= 0)
            await Task.Delay(TimeSpan.FromMilliseconds(remaining + 1));
    }

    private static ValueTask<IZLinkRedisConnection> FixedClock(IDatabase database, long nowMs)
    {
        var proxy = DispatchProxy.Create<IDatabase, ScriptClock>();
        var clock = (ScriptClock)(object)proxy;
        clock.Database = database;
        clock.NowMs = nowMs;
        return ValueTask.FromResult<IZLinkRedisConnection>(clock);
    }

    private class ScriptClock : DispatchProxy, IZLinkRedisConnection
    {
        internal IDatabase Database { get; set; } = null!;

        // Remove the fixture clock argument so the original script sees its usual ARGV.
        private const string Preamble = """
            local fixedNowMs = tonumber(table.remove(ARGV))
            local actualRedis = redis
            local redis = setmetatable({call = function(command, ...)
                if command == 'TIME' then
                    return {math.floor(fixedNowMs / 1000), (fixedNowMs % 1000) * 1000}
                end
                return actualRedis.call(command, ...)
            end}, {__index = actualRedis})

            """;

        internal long NowMs { get; set; }

        public IDatabase GetDatabase() => (IDatabase)(object)this;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        protected override object? Invoke(MethodInfo? method, object?[]? args)
        {
            if (method?.Name == nameof(IDatabase.ScriptEvaluateAsync) && args![0] is string script)
                return Database.ScriptEvaluateAsync(
                    Preamble + script,
                    (RedisKey[]?)args[1],
                    [.. ((RedisValue[]?)args[2] ?? []), NowMs],
                    (CommandFlags)args[3]!
                );
            throw new NotSupportedException(method?.Name);
        }
    }
}
