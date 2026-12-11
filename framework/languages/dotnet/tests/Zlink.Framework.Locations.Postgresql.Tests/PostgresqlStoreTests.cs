using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Npgsql;
using Xunit;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Locations.Postgresql;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Postgresql.Tests;

[CollectionDefinition("postgresql", DisableParallelization = true)]
public sealed class PostgresqlCollection;

[Collection("postgresql")]
public sealed class PostgresqlStoreTests : PostgresqlTestBase
{
    private static ZLinkStoreKey Key(string suffix) =>
        new("tests/" + suffix + "/" + Guid.NewGuid().ToString("N"));

    [Fact]
    public void OptionsRejectInvalidArgumentsBeforeOpeningDatabase()
    {
        Assert.Throws<ArgumentException>(() =>
            new ZLinkPostgresqlLocationStore(new ZLinkPostgresqlLocationOptions())
        );
        Assert.Throws<ArgumentException>(() =>
            new ZLinkPostgresqlRelocationStore(new ZLinkPostgresqlLocationOptions())
        );
    }

    [Fact]
    public async Task WriteReadVersionAndAtomicConflict()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var one = Key("version");
        var two = Key("atomic");
        var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(one, "one"u8.ToArray(), null)])
            )
        );
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(one));
        Assert.Equal("one"u8.ToArray(), found.Value.Bytes.ToArray());
        Assert.Equal(applied.PutVersions[one], found.Value.Version);
        Assert.StartsWith("p1:", found.Value.Version.Value);
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(one, new("p1:0"))],
                    [new ZLinkStoreMutation.Put(two, "bad"u8.ToArray(), null)]
                )
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(two));
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(one, found.Value.Version)],
                    [
                        new ZLinkStoreMutation.Put(one, "two"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(two, "ok"u8.ToArray(), null),
                    ]
                )
            )
        );
        Assert.IsType<ZLinkStoreWriteResult.Conflict>(
            await store.WriteAsync(
                new([new ZLinkStoreCondition.Version(one, found.Value.Version)], [])
            )
        );
    }

    [Fact]
    public async Task ConcurrentCounterContract()
    {
        var options = Options();
        await using var store = new ZLinkPostgresqlLocationStore(options);
        await LocationStoreCounterContract.VerifyConcurrentBatchesAsync(store);
    }

    [Fact]
    public async Task SnapshotRetainsFirstPageAndClock()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var prefix = "scan/" + Guid.NewGuid().ToString("N") + "/";
        var first = new ZLinkStoreKey(prefix + "a");
        var second = new ZLinkStoreKey(prefix + "b");
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(first, "a"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(second, "b"u8.ToArray(), null),
                    ]
                )
            )
        );
        var page1 = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.Single(page1.Items);
        Assert.NotNull(page1.NextCursor);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(new([], [new ZLinkStoreMutation.Delete(second)]))
        );
        var page2 = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(prefix, page1.NextCursor, 1))
            )
            .Value;
        Assert.Single(page2.Items);
        Assert.Equal(second, page2.Items[0].Key);
        Assert.Equal(page1.StoreNow, page2.StoreNow);
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new(prefix, page1.NextCursor, 1))
        );
    }

    [Fact]
    public async Task CursorWithDifferentPrefixDoesNotCloseSnapshot()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        const string prefix = "scan/";
        var first = new ZLinkStoreKey(prefix + "a");
        var second = new ZLinkStoreKey(prefix + "b");
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(first, "a"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(second, "b"u8.ToArray(), null),
                    ]
                )
            )
        );
        var page1 = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.NotNull(page1.NextCursor);
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new("wrong/", page1.NextCursor, 1))
        );
        var page2 = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(prefix, page1.NextCursor, 1))
            )
            .Value;
        Assert.Equal(second, Assert.Single(page2.Items).Key);
    }

    [Fact]
    public async Task SnapshotKeepsChangedDeletedAndExpiredItems()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var prefix = "snapshot-changes/" + Guid.NewGuid().ToString("N") + "/";
        var keys = new[] { "a", "b", "c", "d" }
            .Select(suffix => new ZLinkStoreKey(prefix + suffix))
            .ToArray();
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(keys[0], "a"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(keys[1], "old-b"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(keys[2], "old-c"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(
                            keys[3],
                            "old-d"u8.ToArray(),
                            TimeSpan.FromSeconds(1)
                        ),
                    ]
                )
            )
        );
        var first = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.Equal(keys[0], Assert.Single(first.Items).Key);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(keys[1], "new-b"u8.ToArray(), null),
                        new ZLinkStoreMutation.Delete(keys[2]),
                    ]
                )
            )
        );
        await using var connection = new NpgsqlConnection(Options().ConnectionString);
        await connection.OpenAsync();
        await using (
            var advance = new NpgsqlCommand(
                $"UPDATE \"{Database.Schema}\".zlink_store_clock SET now_ms=now_ms+2000,clock_revision=clock_revision+1 WHERE namespace=@namespace",
                connection
            )
        )
        {
            advance.Parameters.AddWithValue("namespace", Options().Namespace);
            Assert.Equal(1, await advance.ExecuteNonQueryAsync());
        }
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(keys[3]));
        var cursor = first.NextCursor;
        for (var i = 1; i < keys.Length; i++)
        {
            var page = Assert
                .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, cursor, 1)))
                .Value;
            Assert.Equal(keys[i], Assert.Single(page.Items).Key);
            Assert.Equal(
                "old-" + (char)('a' + i),
                Encoding.UTF8.GetString(page.Items[0].Value.Bytes.Span)
            );
            Assert.Equal(first.StoreNow, page.StoreNow);
            cursor = page.NextCursor;
        }
    }

    [Fact]
    public async Task RelocationPutReadRenewAndDelete()
    {
        await using var store = new ZLinkPostgresqlRelocationStore(Options());
        var reference = new ZLinkBlobReference("blob/" + Guid.NewGuid().ToString("N"));
        Assert.IsType<ZLinkBlobReadResult.Missing>(await store.ReadAsync(reference));
        Assert.IsType<ZLinkBlobPutResult.Stored>(
            await store.PutAsync(reference, "alpha"u8.ToArray(), TimeSpan.FromMinutes(1))
        );
        Assert.IsType<ZLinkBlobPutResult.AlreadyStored>(
            await store.PutAsync(reference, "alpha"u8.ToArray(), TimeSpan.FromMinutes(2))
        );
        Assert.IsType<ZLinkBlobPutResult.Conflict>(
            await store.PutAsync(reference, "beta"u8.ToArray(), TimeSpan.FromMinutes(2))
        );
        Assert.Equal(
            "alpha"u8.ToArray(),
            Assert
                .IsType<ZLinkBlobReadResult.Found>(await store.ReadAsync(reference))
                .Bytes.ToArray()
        );
        Assert.IsType<ZLinkBlobRenewResult.Renewed>(
            await store.RenewAsync(reference, TimeSpan.FromMinutes(2))
        );
        await store.DeleteAsync(reference);
        Assert.IsType<ZLinkBlobReadResult.Missing>(await store.ReadAsync(reference));
        Assert.IsType<ZLinkBlobRenewResult.Missing>(
            await store.RenewAsync(reference, TimeSpan.FromMinutes(1))
        );
    }

    [Fact]
    public async Task QuotedSchemaNameWorks()
    {
        var options = Options();
        options.Schema = "zlink' weird " + Guid.NewGuid().ToString("N");
        options.Namespace = "ns_" + Guid.NewGuid().ToString("N");
        await using (var connection = new NpgsqlConnection(options.ConnectionString))
        {
            await connection.OpenAsync();
            await using var create = new NpgsqlCommand(
                $"CREATE SCHEMA \"{options.Schema}\"",
                connection
            );
            await create.ExecuteNonQueryAsync();
        }
        await Database.InitializeSchemaAsync(options.Schema, options.Namespace);
        await using var store = new ZLinkPostgresqlLocationStore(options);
        var key = Key("schema");
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(key, "value"u8.ToArray(), null)])
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key));
    }

    [Fact]
    public async Task ClockAdvancesThroughManager()
    {
        await using var adminRun = Database.StartClockProcess();
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var key = Key("clock");
        var before = Assert
            .IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(key))
            .StoreNow;
        await Task.Delay(TimeSpan.FromSeconds(3));
        var after = Assert
            .IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(key))
            .StoreNow;
        Assert.True(after > before, $"Clock did not advance: {before} -> {after}");
    }

    [SkippableFact]
    public async Task ProviderHostClockDoesNotSetStoreNowOrExpiry()
    {
        Skip.If(
            Environment.GetEnvironmentVariable("P6841J_CLOCK_OFFSET_FILE") is null,
            "A wall clock offset is required for this test."
        );
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var key = Key("provider-clock");
        var wall = DateTimeOffset.UtcNow;
        var before = Assert
            .IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(key))
            .StoreNow;
        Assert.True(wall - before > TimeSpan.FromHours(12));
        var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [new ZLinkStoreMutation.Put(key, "value"u8.ToArray(), TimeSpan.FromMinutes(1))]
                )
            )
        );
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key));
        Assert.Equal(applied.PutVersions[key], found.Value.Version);
        Assert.InRange((found.Value.ExpiresAt!.Value - found.Value.StoreNow).TotalSeconds, 59, 61);
        var page = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(key.Value, null, 1)))
            .Value;
        Assert.Equal(key, Assert.Single(page.Items).Key);
        Assert.Equal(found.Value.StoreNow, page.StoreNow);
    }

    [Fact]
    public async Task EncodedFourMiBBatchDoesNotBlockUnrelatedWriter()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        await using var other = new ZLinkPostgresqlLocationStore(Options());
        var prefix = "large/" + Guid.NewGuid().ToString("N") + "/";
        var mutations = Enumerable
            .Range(0, 2048)
            .Select(i =>
                (ZLinkStoreMutation)
                    new ZLinkStoreMutation.Put(
                        new(prefix + i.ToString("D4")),
                        new byte[i < 3 ? 1024 * 1024 : 450],
                        null
                    )
            )
            .ToArray();
        var big = store.WriteAsync(new([], mutations)).AsTask();
        await Task.Delay(100);
        var started = Stopwatch.GetTimestamp();
        var small = await other.WriteAsync(
            new([], [new ZLinkStoreMutation.Put(Key("lease"), "lease"u8.ToArray(), null)])
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(small);
        Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(3));
        Assert.IsType<ZLinkStoreWriteResult.Applied>(await big);
        Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(new(prefix + "2047")));
    }

    [Fact]
    public async Task MaximumBatchAllowsClockWriterAndVersionedOwnerRenewal()
    {
        await using var adminRun = Database.StartClockProcess();
        var options = Options();
        var application = "batch-" + Guid.NewGuid().ToString("N");
        options.ConnectionString += ";Application Name=" + application;
        await using var batchStore = new ZLinkPostgresqlLocationStore(options);
        await using var writer = new ZLinkPostgresqlLocationStore(Options());
        await using var owner = new ZLinkPostgresqlLocationStore(Options());
        var lease = Key("owner-lease");
        var old = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await owner.WriteAsync(
                new(
                    [],
                    [new ZLinkStoreMutation.Put(lease, "old"u8.ToArray(), TimeSpan.FromMinutes(1))]
                )
            )
        );
        var prefix = "large-concurrent/" + Guid.NewGuid().ToString("N") + "/";
        var first = new ZLinkStoreKey(prefix + "0000");
        var mutations = Enumerable
            .Range(0, 2048)
            .Select(i =>
                (ZLinkStoreMutation)
                    new ZLinkStoreMutation.Put(
                        new(prefix + i.ToString("D4")),
                        new byte[i < 3 ? 1024 * 1024 : 450],
                        null
                    )
            )
            .ToArray();
        await using var connection = new NpgsqlConnection(Options().ConnectionString);
        await connection.OpenAsync();
        var hex = Convert.ToHexString(Encoding.UTF8.GetBytes(first.Value));
        await using (
            var install = new NpgsqlCommand(
                $"""
                CREATE FUNCTION "{Database.Schema}".pause_batch() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                  IF NEW.key=decode('{hex}','hex') THEN PERFORM pg_sleep(4); END IF;
                  RETURN NEW;
                END $$;
                CREATE TRIGGER pause_batch BEFORE INSERT ON "{Database.Schema}".zlink_location_record
                FOR EACH ROW EXECUTE FUNCTION "{Database.Schema}".pause_batch();
                """,
                connection
            )
        )
            await install.ExecuteNonQueryAsync();
        try
        {
            var clockKey = Key("clock-probe");
            var clockBefore = Assert
                .IsType<ZLinkStoreReadResult.Missing>(await writer.ReadAsync(clockKey))
                .StoreNow;
            // The run process was just started: measure from an observed clock update, not from its startup.
            var clockStarted = Stopwatch.GetTimestamp();
            var clockObserved = false;
            while (
                !clockObserved && Stopwatch.GetElapsedTime(clockStarted) < TimeSpan.FromSeconds(8)
            )
            {
                await Task.Delay(50);
                if (
                    await writer.ReadAsync(clockKey) is ZLinkStoreReadResult.Missing current
                    && current.StoreNow > clockBefore
                )
                {
                    clockBefore = current.StoreNow;
                    clockObserved = true;
                }
            }
            Assert.True(clockObserved, "The admin run process did not advance the Store clock.");
            var batchStarted = Stopwatch.GetTimestamp();
            var batch = batchStore.WriteAsync(new([], mutations)).AsTask();
            var sleeping = false;
            for (var i = 0; i < 100 && !sleeping; i++)
            {
                await using var activity = new NpgsqlCommand(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=@name AND wait_event='PgSleep')",
                    connection
                );
                activity.Parameters.AddWithValue("name", application);
                sleeping = (bool)(await activity.ExecuteScalarAsync() ?? false);
                if (!sleeping)
                    await Task.Delay(50);
            }
            Assert.True(sleeping, "The 2,048-key batch did not enter its mutation phase.");
            var writerStarted = Stopwatch.GetTimestamp();
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await writer.WriteAsync(
                    new(
                        [],
                        [new ZLinkStoreMutation.Put(Key("other-writer"), "value"u8.ToArray(), null)]
                    )
                )
            );
            Assert.True(Stopwatch.GetElapsedTime(writerStarted) < TimeSpan.FromSeconds(3));
            var renewalStarted = Stopwatch.GetTimestamp();
            var renewed = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await owner.WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Version(lease, old.PutVersions[lease])],
                        [
                            new ZLinkStoreMutation.Put(
                                lease,
                                "renewed"u8.ToArray(),
                                TimeSpan.FromMinutes(1)
                            ),
                        ]
                    )
                )
            );
            Assert.True(Stopwatch.GetElapsedTime(renewalStarted) < TimeSpan.FromSeconds(3));
            Assert.Equal(
                renewed.PutVersions[lease],
                Assert
                    .IsType<ZLinkStoreReadResult.Found>(await owner.ReadAsync(lease))
                    .Value.Version
            );
            await Task.Delay(1100);
            var during = Assert
                .IsType<ZLinkStoreReadResult.Missing>(await writer.ReadAsync(clockKey))
                .StoreNow;
            Assert.True(during > clockBefore, "The Store clock stopped during batch mutation.");
            Assert.IsType<ZLinkStoreWriteResult.Applied>(await batch);
            var elapsed = Stopwatch.GetElapsedTime(batchStarted);
            var after = Assert
                .IsType<ZLinkStoreReadResult.Missing>(await writer.ReadAsync(clockKey))
                .StoreNow;
            Assert.True(after >= during);
            Assert.True(
                (after - clockBefore).TotalMilliseconds
                    <= 1.01 * 1.0005 * elapsed.TotalMilliseconds + 1010
            );
        }
        finally
        {
            await using var remove = new NpgsqlCommand(
                $"""
                DROP TRIGGER pause_batch ON "{Database.Schema}".zlink_location_record;
                DROP FUNCTION "{Database.Schema}".pause_batch();
                """,
                connection
            );
            await remove.ExecuteNonQueryAsync();
        }
    }

    [Fact]
    public async Task MaximumPrefixAndKeyCursorStaysWithinLimit()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var prefix = "p" + new string('x', 1022);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(new(prefix + "a"), "a"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(new(prefix + "b"), "b"u8.ToArray(), null),
                    ]
                )
            )
        );
        var page = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.NotNull(page.NextCursor);
        Assert.True(Encoding.UTF8.GetByteCount(page.NextCursor.Value.Value) <= 4096);
    }

    [Fact]
    public async Task MissingClockIsStoreFailure()
    {
        var options = Options();
        options.Namespace = "absent-" + Guid.NewGuid().ToString("N");
        await using var store = new ZLinkPostgresqlLocationStore(options);
        await Assert.ThrowsAsync<IOException>(() => store.ReadAsync(Key("absent")).AsTask());
    }

    [Fact]
    public async Task ReadOnlySessionIsStoreFailure()
    {
        var options = Options();
        options.ConnectionString += ";Options=-c default_transaction_read_only=on";
        await VerifyReadOnlyOperations(options);
    }

    [SkippableFact]
    public async Task ReadOnlyServerIsStoreFailure()
    {
        Skip.If(
            Environment.GetEnvironmentVariable("P6841K_READONLY_SERVER") != "1",
            "The PostgreSQL server must have default_transaction_read_only=on."
        );
        var options = Options();
        options.ConnectionString += ";Pooling=false";
        await using (var connection = new NpgsqlConnection(options.ConnectionString))
        {
            await connection.OpenAsync();
            await using var setting = new NpgsqlCommand(
                "SHOW default_transaction_read_only",
                connection
            );
            Assert.Equal("on", await setting.ExecuteScalarAsync());
        }
        await VerifyReadOnlyOperations(options);
    }

    internal static async Task VerifyReadOnlyOperations(ZLinkPostgresqlLocationOptions options)
    {
        await using var store = new ZLinkPostgresqlLocationStore(options);
        await using var relocation = new ZLinkPostgresqlRelocationStore(options);
        await Assert.ThrowsAsync<IOException>(() => store.ReadAsync(Key("readonly")).AsTask());
        await Assert.ThrowsAsync<IOException>(() => store.WriteAsync(new([], [])).AsTask());
        await Assert.ThrowsAsync<IOException>(() =>
            store.ScanAsync(new("readonly/", null, 1)).AsTask()
        );
        var reference = new ZLinkBlobReference("readonly/" + Guid.NewGuid().ToString("N"));
        await Assert.ThrowsAsync<IOException>(() => relocation.ReadAsync(reference).AsTask());
        await Assert.ThrowsAsync<IOException>(() =>
            relocation.PutAsync(reference, "value"u8.ToArray(), TimeSpan.FromMinutes(1)).AsTask()
        );
        await Assert.ThrowsAsync<IOException>(() =>
            relocation.RenewAsync(reference, TimeSpan.FromMinutes(1)).AsTask()
        );
        await Assert.ThrowsAsync<IOException>(() => relocation.DeleteAsync(reference).AsTask());
    }

    [Fact]
    [Trait("Postgresql", "Long")]
    public async Task SnapshotExpiresAfterFiveMinutesAndClosesTransaction()
    {
        var options = Options();
        var application = "snapshot-expiry-" + Guid.NewGuid().ToString("N");
        options.ConnectionString += ";Application Name=" + application;
        await using var store = new ZLinkPostgresqlLocationStore(options);
        var prefix = "five-minute/" + Guid.NewGuid().ToString("N") + "/";
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(new(prefix + "a"), "a"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(new(prefix + "b"), "b"u8.ToArray(), null),
                    ]
                )
            )
        );
        var page = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.NotNull(page.NextCursor);
        await Task.Delay(TimeSpan.FromMinutes(5) + TimeSpan.FromSeconds(2));
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new(prefix, page.NextCursor, 1))
        );
        await using var connection = new NpgsqlConnection(Options().ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name=@name AND state='idle in transaction'",
            connection
        );
        command.Parameters.AddWithValue("name", application);
        Assert.Equal(0L, (long)(await command.ExecuteScalarAsync() ?? -1L));
    }

    [Fact]
    public async Task DisconnectedSnapshotCursorExpires()
    {
        var options = Options();
        var application = "snapshot-" + Guid.NewGuid().ToString("N");
        options.ConnectionString += ";Application Name=" + application;
        await using var store = new ZLinkPostgresqlLocationStore(options);
        var prefix = "lost/" + Guid.NewGuid().ToString("N") + "/";
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(new(prefix + "a"), "a"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(new(prefix + "b"), "b"u8.ToArray(), null),
                    ]
                )
            )
        );
        var page = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.NotNull(page.NextCursor);
        await using var connection = new NpgsqlConnection(Options().ConnectionString);
        await connection.OpenAsync();
        await using var terminate = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name=@name AND state='idle in transaction'",
            connection
        );
        terminate.Parameters.AddWithValue("name", application);
        Assert.True((bool)(await terminate.ExecuteScalarAsync() ?? false));
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new(prefix, page.NextCursor, 1))
        );
    }

    [Fact]
    public async Task FifthSnapshotFailsAndCursorIsBounded()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var prefixes = Enumerable
            .Range(0, 5)
            .Select(i => "snap/" + Guid.NewGuid().ToString("N") + "/" + i)
            .ToArray();
        foreach (var prefix in prefixes)
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await store.WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(new(prefix + "a"), "a"u8.ToArray(), null),
                            new ZLinkStoreMutation.Put(new(prefix + "b"), "b"u8.ToArray(), null),
                        ]
                    )
                )
            );
        var cursors = new List<ZLinkStoreScanCursor>();
        foreach (var prefix in prefixes.Take(4))
        {
            var page = Assert
                .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
                .Value;
            Assert.NotNull(page.NextCursor);
            Assert.True(Encoding.UTF8.GetByteCount(page.NextCursor.Value.Value) <= 4096);
            cursors.Add(page.NextCursor.Value);
        }
        await Assert.ThrowsAsync<IOException>(() =>
            store.ScanAsync(new(prefixes[4], null, 1)).AsTask()
        );
        Assert.IsType<ZLinkStoreScanResult.Expired>(
            await store.ScanAsync(new(prefixes[1], cursors[0], 1))
        );
    }

    [Fact]
    public async Task MaximumUniqueKeyBatchIsAtomic()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var prefix = "max/" + Guid.NewGuid().ToString("N") + "/";
        var mutations = Enumerable
            .Range(0, 2048)
            .Select(i =>
                (ZLinkStoreMutation)
                    new ZLinkStoreMutation.Put(
                        new(prefix + i.ToString("D4")),
                        new byte[] { 1 },
                        null
                    )
            )
            .ToArray();
        Assert.IsType<ZLinkStoreWriteResult.Applied>(await store.WriteAsync(new([], mutations)));
        Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(new(prefix + "2047")));
    }

    [SkippableFact]
    public async Task MeasureMaximumBatchAndOwnerRenewal()
    {
        Skip.If(Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_BENCHMARK_LOG") is null);
        var path = Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_BENCHMARK_LOG")!;
        await using var batchStore = new ZLinkPostgresqlLocationStore(Options());
        await using var owner = new ZLinkPostgresqlLocationStore(Options());
        var lease = Key("benchmark-lease");
        var version = Assert
            .IsType<ZLinkStoreWriteResult.Applied>(
                await owner.WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                lease,
                                "lease"u8.ToArray(),
                                TimeSpan.FromMinutes(1)
                            ),
                        ]
                    )
                )
            )
            .PutVersions[lease];
        for (var sample = 1; sample <= 5; sample++)
        {
            var prefix = "benchmark/" + Guid.NewGuid().ToString("N") + "/";
            var mutations = Enumerable
                .Range(0, 2048)
                .Select(i =>
                    (ZLinkStoreMutation)
                        new ZLinkStoreMutation.Put(
                            new(prefix + i.ToString("D4")),
                            new byte[] { 1 },
                            null
                        )
                )
                .ToArray();
            var batchStart = Stopwatch.GetTimestamp();
            var batch = batchStore.WriteAsync(new([], mutations)).AsTask();
            await Task.Delay(1);
            var leaseStart = Stopwatch.GetTimestamp();
            var renewed = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await owner.WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Version(lease, version)],
                        [
                            new ZLinkStoreMutation.Put(
                                lease,
                                "lease"u8.ToArray(),
                                TimeSpan.FromMinutes(1)
                            ),
                        ]
                    )
                )
            );
            var leaseMs = Stopwatch.GetElapsedTime(leaseStart).TotalMilliseconds;
            version = renewed.PutVersions[lease];
            Assert.IsType<ZLinkStoreWriteResult.Applied>(await batch);
            await File.AppendAllTextAsync(
                path,
                $"sample={sample} batch_ms={Stopwatch.GetElapsedTime(batchStart).TotalMilliseconds:F3} owner_lease_ms={leaseMs:F3}{Environment.NewLine}"
            );
        }
    }

    [Fact]
    public async Task ScanPassesMoreThanOneThousandConsecutiveExpiredRows()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var prefix = "expired-scan/" + Guid.NewGuid().ToString("N") + "/";
        await using var connection = new NpgsqlConnection(Options().ConnectionString);
        await connection.OpenAsync();
        await using (
            var seed = new NpgsqlCommand(
                $"""
                INSERT INTO "{Database.Schema}".zlink_location_record(namespace,key,value,version,expires_ms)
                SELECT @namespace,convert_to(@prefix || lpad(n::text,4,'0'),'UTF8'),decode('31','hex'),
                       nextval('"{Database.Schema}".zlink_location_version'),
                       CASE WHEN n < 1201 THEN (SELECT now_ms-1 FROM "{Database.Schema}".zlink_store_clock WHERE namespace=@namespace)
                            ELSE NULL END
                  FROM generate_series(0,1202) AS n
                """,
                connection
            )
        )
        {
            seed.Parameters.AddWithValue("namespace", Options().Namespace);
            seed.Parameters.AddWithValue("prefix", prefix);
            Assert.Equal(1203, await seed.ExecuteNonQueryAsync());
        }
        var first = Assert
            .IsType<ZLinkStoreScanResult.Page>(await store.ScanAsync(new(prefix, null, 1)))
            .Value;
        Assert.Single(first.Items);
        Assert.Equal(new ZLinkStoreKey(prefix + "1201"), first.Items[0].Key);
        Assert.NotNull(first.NextCursor);
        var second = Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new(prefix, first.NextCursor, 1))
            )
            .Value;
        Assert.Single(second.Items);
        Assert.Equal(new ZLinkStoreKey(prefix + "1202"), second.Items[0].Key);
        Assert.Equal(first.StoreNow, second.StoreNow);
    }

    [SkippableFact]
    public async Task MeasureScanInLargeNamespace()
    {
        Skip.If(Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_SCAN_BENCHMARK_LOG") is null);
        var path = Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_SCAN_BENCHMARK_LOG")!;
        var root = "scanbench/" + Guid.NewGuid().ToString("N") + "/";
        var prefix = root + "in/";
        await using var connection = new NpgsqlConnection(Options().ConnectionString);
        await connection.OpenAsync();
        await using (
            var seed = new NpgsqlCommand(
                $"""
                INSERT INTO "{Database.Schema}".zlink_location_record(namespace,key,value,version,expires_ms)
                SELECT @namespace,convert_to(@prefix || 'in/' || lpad(n::text,6,'0'),'UTF8'),decode('31','hex'),
                       nextval('"{Database.Schema}".zlink_location_version'),
                       CASE WHEN n % 5 = 0 THEN (SELECT now_ms-1 FROM "{Database.Schema}".zlink_store_clock WHERE namespace=@namespace) ELSE NULL END
                  FROM generate_series(0,999) AS n
                UNION ALL
                SELECT @namespace,convert_to(@prefix || 'out/' || lpad(n::text,6,'0'),'UTF8'),decode('31','hex'),
                       nextval('"{Database.Schema}".zlink_location_version'),NULL
                  FROM generate_series(0,98999) AS n
                """,
                connection
            )
        )
        {
            seed.Parameters.AddWithValue("namespace", Options().Namespace);
            seed.Parameters.AddWithValue("prefix", root);
            Assert.Equal(100000, await seed.ExecuteNonQueryAsync());
        }
        foreach (
            var (name, predicate) in new[]
            {
                (
                    "before",
                    "substring(key from 1 for @length)=@prefix AND key>@cursor ORDER BY key"
                ),
                ("after", "key>=@prefix AND key<@upper AND key>@cursor ORDER BY key LIMIT 101"),
            }
        )
        {
            await using var plan = new NpgsqlCommand(
                $"EXPLAIN (ANALYZE, FORMAT JSON) SELECT key,value,version,expires_ms FROM \"{Database.Schema}\".zlink_location_record WHERE namespace=@namespace AND {predicate}",
                connection
            );
            plan.Parameters.AddWithValue("namespace", Options().Namespace);
            plan.Parameters.AddWithValue("prefix", Encoding.UTF8.GetBytes(prefix));
            plan.Parameters.AddWithValue("cursor", Array.Empty<byte>());
            if (name == "before")
                plan.Parameters.AddWithValue("length", Encoding.UTF8.GetByteCount(prefix));
            else
                plan.Parameters.AddWithValue("upper", Encoding.UTF8.GetBytes(root + "in0"));
            using var json = JsonDocument.Parse((string)(await plan.ExecuteScalarAsync())!);
            var rows = json.RootElement[0]
                .GetProperty("Plan")
                .GetProperty("Actual Rows")
                .GetDouble();
            await File.AppendAllTextAsync(
                path,
                $"explain={name} first_query_result_rows={rows}{Environment.NewLine}"
            );
        }
        for (var sample = 1; sample <= 5; sample++)
        {
            await using var store = new ZLinkPostgresqlLocationStore(Options());
            ZLinkStoreScanCursor? cursor = null;
            var elapsed = Stopwatch.StartNew();
            var pageTimes = new List<double>();
            var keys = new List<string>();
            do
            {
                var pageStart = Stopwatch.GetTimestamp();
                var page = Assert
                    .IsType<ZLinkStoreScanResult.Page>(
                        await store.ScanAsync(new(prefix, cursor, 100))
                    )
                    .Value;
                pageTimes.Add(Stopwatch.GetElapsedTime(pageStart).TotalMilliseconds);
                keys.AddRange(page.Items.Select(item => item.Key.Value));
                cursor = page.NextCursor;
            } while (cursor is not null);
            elapsed.Stop();
            Assert.Equal(800, keys.Count);
            Assert.Equal(800, keys.Distinct().Count());
            Assert.True(keys.SequenceEqual(keys.Order(StringComparer.Ordinal)));
            await File.AppendAllTextAsync(
                path,
                $"sample={sample} pages={pageTimes.Count} first_page_ms={pageTimes[0]:F3} page_ms={string.Join(',', pageTimes.Select(ms => ms.ToString("F3", System.Globalization.CultureInfo.InvariantCulture)))} total_ms={elapsed.Elapsed.TotalMilliseconds:F3}{Environment.NewLine}"
            );
        }
    }

    [Fact]
    public async Task ExpiryBetweenConditionAndCommitRechecksVersion()
    {
        var options = Options();
        var application = "expiry-" + Guid.NewGuid().ToString("N");
        options.ConnectionString += ";Application Name=" + application;
        await using var store = new ZLinkPostgresqlLocationStore(options);
        var guarded = Key("expiry-guard");
        var mutation = Key("expiry-mutation");
        var initial = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(guarded, "guard"u8.ToArray(), null)])
            )
        );
        await using var connection = new NpgsqlConnection(Options().ConnectionString);
        await connection.OpenAsync();
        await using (
            var expiry = new NpgsqlCommand(
                $"""
                UPDATE "{Database.Schema}".zlink_location_record SET expires_ms=(SELECT now_ms+2000 FROM "{Database.Schema}".zlink_store_clock WHERE namespace=@namespace)
                WHERE namespace=@namespace AND key=@key
                """,
                connection
            )
        )
        {
            expiry.Parameters.AddWithValue("namespace", Options().Namespace);
            expiry.Parameters.AddWithValue("key", Encoding.UTF8.GetBytes(guarded.Value));
            Assert.Equal(1, await expiry.ExecuteNonQueryAsync());
        }
        var hex = Convert.ToHexString(Encoding.UTF8.GetBytes(mutation.Value));
        await using (
            var install = new NpgsqlCommand(
                $"""
                CREATE FUNCTION "{Database.Schema}".pause_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                  IF NEW.key=decode('{hex}','hex') THEN PERFORM pg_sleep(4); END IF;
                  RETURN NEW;
                END $$;
                CREATE TRIGGER pause_mutation BEFORE INSERT ON "{Database.Schema}".zlink_location_record
                FOR EACH ROW EXECUTE FUNCTION "{Database.Schema}".pause_mutation();
                """,
                connection
            )
        )
            await install.ExecuteNonQueryAsync();
        try
        {
            var write = store
                .WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Version(guarded, initial.PutVersions[guarded])],
                        [new ZLinkStoreMutation.Put(mutation, "mutation"u8.ToArray(), null)]
                    )
                )
                .AsTask();
            var sleeping = false;
            for (var i = 0; i < 100 && !sleeping; i++)
            {
                await using var activity = new NpgsqlCommand(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=@name AND wait_event='PgSleep')",
                    connection
                );
                activity.Parameters.AddWithValue("name", application);
                sleeping = (bool)(await activity.ExecuteScalarAsync() ?? false);
                if (!sleeping)
                    await Task.Delay(50);
            }
            Assert.True(sleeping, "The mutation did not reach the injected pause.");
            await using (
                var advance = new NpgsqlCommand(
                    $"UPDATE \"{Database.Schema}\".zlink_store_clock SET now_ms=now_ms+10000,clock_revision=clock_revision+1 WHERE namespace=@namespace",
                    connection
                )
            )
            {
                advance.Parameters.AddWithValue("namespace", Options().Namespace);
                Assert.Equal(1, await advance.ExecuteNonQueryAsync());
            }
            Assert.IsType<ZLinkStoreWriteResult.Conflict>(await write);
            Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(guarded));
            Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(mutation));
        }
        finally
        {
            await using var remove = new NpgsqlCommand(
                $"""
                DROP TRIGGER pause_mutation ON "{Database.Schema}".zlink_location_record;
                DROP FUNCTION "{Database.Schema}".pause_mutation();
                """,
                connection
            );
            await remove.ExecuteNonQueryAsync();
        }
    }

    [Fact]
    public async Task InjectedAdvisoryLockCollisionCompletesOppositeOrderBatches()
    {
        var prefix = "lock-collision/" + Guid.NewGuid().ToString("N") + "/";
        var a = new ZLinkStoreKey(prefix + "a");
        var b = new ZLinkStoreKey(prefix + "b");
        var c = new ZLinkStoreKey(prefix + "c");
        long Collision(ZLinkStoreKey key) => key == c ? 20 : 10;
        await using var first = new ZLinkPostgresqlLocationStore(Options(), Collision);
        await using var second = new ZLinkPostgresqlLocationStore(Options(), Collision);
        Assert.Equal(new long[] { 10, 20 }, first.LockNumbers([a, b, c]));
        Assert.Equal(new long[] { 10, 20 }, second.LockNumbers([c, b, a]));
        var left = first
            .WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(a, "a"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(b, "b"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(c, "left"u8.ToArray(), null),
                    ]
                )
            )
            .AsTask();
        var right = second
            .WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(c, "right"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(b, "b"u8.ToArray(), null),
                        new ZLinkStoreMutation.Put(a, "a"u8.ToArray(), null),
                    ]
                )
            )
            .AsTask();
        var results = await Task.WhenAll(left, right).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.All(results, result => Assert.IsType<ZLinkStoreWriteResult.Applied>(result));
        Assert.IsType<ZLinkStoreReadResult.Found>(await first.ReadAsync(a));
        Assert.IsType<ZLinkStoreReadResult.Found>(await first.ReadAsync(b));
        Assert.IsType<ZLinkStoreReadResult.Found>(await first.ReadAsync(c));
    }

    [Fact]
    public async Task CorruptExpiryIsStoreFailure()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        var key = Key("corrupt");
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(key, new byte[] { 1 }, null)])
            )
        );
        await using var connection = new NpgsqlConnection(Options().ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"UPDATE \"{Database.Schema}\".zlink_location_record SET expires_ms=9223372036855 WHERE namespace=@name AND key=@key",
            connection
        );
        command.Parameters.AddWithValue("name", Options().Namespace);
        command.Parameters.AddWithValue("key", Encoding.UTF8.GetBytes(key.Value));
        Assert.Equal(1, await command.ExecuteNonQueryAsync());
        await Assert.ThrowsAsync<IOException>(() => store.ReadAsync(key).AsTask());
    }

    [Fact]
    public async Task DisposeRejectsNewOperations()
    {
        var store = new ZLinkPostgresqlLocationStore(Options());
        await store.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            store.ReadAsync(Key("disposed")).AsTask()
        );
    }
}
