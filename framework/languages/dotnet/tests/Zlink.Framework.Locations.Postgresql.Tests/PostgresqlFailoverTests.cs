using Xunit;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Locations.Postgresql;

namespace Zlink.Framework.Locations.Postgresql.Tests;

[Collection("postgresql")]
public sealed class PostgresqlFailoverTests : PostgresqlTestBase
{
    protected override string? ConnectionString =>
        Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_FAILOVER_TEST") == "1"
            ? Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_PRIMARY_CONNECTION_STRING")
            : null;

    private ZLinkPostgresqlLocationOptions Options(string name, int timeout = 5000) =>
        new()
        {
            ConnectionString = Environment.GetEnvironmentVariable(name)!,
            Schema = Database.Schema,
            Namespace = Database.Namespace,
            OperationTimeout = TimeSpan.FromMilliseconds(timeout),
        };

    private static void RequireCluster() =>
        Skip.If(
            Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_FAILOVER_TEST") != "1",
            "The synchronous PostgreSQL test cluster is not configured."
        );

    [SkippableFact]
    public async Task StandbyRejectsReadsAndWrites()
    {
        RequireCluster();
        await using var standby = new ZLinkPostgresqlLocationStore(
            Options("ZLINK_POSTGRESQL_STANDBY_CONNECTION_STRING")
        );
        await Assert.ThrowsAsync<IOException>(() =>
            standby.ReadAsync(new("failover/committed")).AsTask()
        );
        await Assert.ThrowsAsync<IOException>(() => standby.WriteAsync(new([], [])).AsTask());
        await Assert.ThrowsAsync<IOException>(() =>
            standby.ScanAsync(new("failover/", null, 1)).AsTask()
        );
        await using var relocation = new ZLinkPostgresqlRelocationStore(
            Options("ZLINK_POSTGRESQL_STANDBY_CONNECTION_STRING")
        );
        await Assert.ThrowsAsync<IOException>(() =>
            relocation.ReadAsync(new("failover/blob")).AsTask()
        );
        await Assert.ThrowsAsync<IOException>(() =>
            relocation
                .PutAsync(new("failover/blob"), "x"u8.ToArray(), TimeSpan.FromMinutes(1))
                .AsTask()
        );
        await Assert.ThrowsAsync<IOException>(() =>
            relocation.RenewAsync(new("failover/blob"), TimeSpan.FromMinutes(1)).AsTask()
        );
        await Assert.ThrowsAsync<IOException>(() =>
            relocation.DeleteAsync(new("failover/blob")).AsTask()
        );
    }

    [SkippableFact]
    public async Task DisconnectedSynchronousStandbyTimesOut()
    {
        RequireCluster();
        await using var primary = new ZLinkPostgresqlLocationStore(
            Options("ZLINK_POSTGRESQL_PRIMARY_CONNECTION_STRING", 2000)
        );
        await Assert.ThrowsAsync<IOException>(() =>
            primary
                .WriteAsync(
                    new(
                        [],
                        [new ZLinkStoreMutation.Put(new("failover/timeout"), "x"u8.ToArray(), null)]
                    )
                )
                .AsTask()
        );
    }

    [SkippableFact]
    public async Task TimedOutCommitIsReconstructedByRead()
    {
        RequireCluster();
        await using var primary = new ZLinkPostgresqlLocationStore(
            Options("ZLINK_POSTGRESQL_PRIMARY_CONNECTION_STRING")
        );
        var read = Assert.IsType<ZLinkStoreReadResult.Found>(
            await primary.ReadAsync(new("failover/timeout"))
        );
        Assert.Equal("x"u8.ToArray(), read.Value.Bytes.ToArray());
        Assert.StartsWith("p1:", read.Value.Version.Value);
    }

    [SkippableFact]
    public async Task PrimaryCommitsToSynchronousStandby()
    {
        RequireCluster();
        await using var primary = new ZLinkPostgresqlLocationStore(
            Options("ZLINK_POSTGRESQL_PRIMARY_CONNECTION_STRING")
        );
        var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await primary.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            new("failover/committed"),
                            "committed"u8.ToArray(),
                            null
                        ),
                    ]
                )
            )
        );
        Assert.Equal(
            applied.PutVersions[new("failover/committed")],
            Assert
                .IsType<ZLinkStoreReadResult.Found>(
                    await primary.ReadAsync(new("failover/committed"))
                )
                .Value.Version
        );
    }

    [SkippableFact]
    public async Task PrimaryKilledWhileCommitAwaitsApplyReturnsUnknown()
    {
        RequireCluster();
        await using var primary = new ZLinkPostgresqlLocationStore(
            Options("ZLINK_POSTGRESQL_PRIMARY_CONNECTION_STRING", 15000)
        );
        await Assert.ThrowsAsync<IOException>(() =>
            primary
                .WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                new("failover/unknown"),
                                "unknown"u8.ToArray(),
                                null
                            ),
                        ]
                    )
                )
                .AsTask()
        );
    }

    [SkippableFact]
    public async Task PromotedStoreReconstructsUnknownCommitByRead()
    {
        RequireCluster();
        await using var promoted = new ZLinkPostgresqlLocationStore(
            Options("ZLINK_POSTGRESQL_STANDBY_CONNECTION_STRING")
        );
        var result = await promoted.ReadAsync(new("failover/unknown"));
        if (result is ZLinkStoreReadResult.Found found)
        {
            Assert.Equal("unknown"u8.ToArray(), found.Value.Bytes.ToArray());
            Assert.StartsWith("p1:", found.Value.Version.Value);
        }
        else
            Assert.IsType<ZLinkStoreReadResult.Missing>(result);
    }

    [SkippableFact]
    public async Task PromotionRetainsAcknowledgedVersionAndSequence()
    {
        RequireCluster();
        var expected = Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_EXPECTED_VERSION")!;
        await using var promoted = new ZLinkPostgresqlLocationStore(
            Options("ZLINK_POSTGRESQL_STANDBY_CONNECTION_STRING")
        );
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(
            await promoted.ReadAsync(new("failover/committed"))
        );
        Assert.Equal(expected, found.Value.Version.Value);
        Assert.Equal("committed"u8.ToArray(), found.Value.Bytes.ToArray());
        var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await promoted.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            new("failover/after-promotion"),
                            "new"u8.ToArray(),
                            null
                        ),
                    ]
                )
            )
        );
        Assert.True(
            long.Parse(applied.PutVersions[new("failover/after-promotion")].Value.AsSpan(3))
                > long.Parse(expected.AsSpan(3))
        );
    }
}
