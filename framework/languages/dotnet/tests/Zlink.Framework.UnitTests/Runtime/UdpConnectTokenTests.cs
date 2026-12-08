using System.Security.Cryptography;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed class UdpConnectTokenTests
{
    private const string Spot = "127.0.0.1:4000";
    private const ulong Client = 42;
    private static readonly DateTimeOffset StartedAt = DateTimeOffset.UnixEpoch.AddMinutes(1);
    private static readonly DateTimeOffset IssuedAt = StartedAt.AddSeconds(5);
    private static readonly byte[] Hash = SHA256.HashData("token"u8);

    [Fact]
    public void token_reuse()
    {
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, new TestClock(IssuedAt));

        Assert.Equal(ZLinkUdpTokenValidation.Accepted, Reserve(registry, out var reservation));
        registry.Commit(Assert.IsType<ZLinkUdpConnectTokenRegistry.Reservation>(reservation));

        Assert.Equal(ZLinkUdpTokenValidation.Spent, Reserve(registry, out var replay));
        Assert.Null(replay);
    }

    [Fact]
    public void token_auth_failure()
    {
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, new TestClock(IssuedAt));

        Assert.Equal(
            ZLinkUdpTokenValidation.WrongClient,
            Reserve(registry, out var wrongClient, client: Client + 1)
        );
        Assert.Null(wrongClient);
        Assert.Equal(ZLinkUdpTokenValidation.Accepted, Reserve(registry, out var beforeFailure));
        var failed = Assert.IsType<ZLinkUdpConnectTokenRegistry.Reservation>(beforeFailure);
        registry.Release(failed);

        Assert.Equal(ZLinkUdpTokenValidation.Accepted, Reserve(registry, out var retry));
        registry.Release(failed);
        registry.Commit(failed);
        Assert.Equal(ZLinkUdpTokenValidation.Spent, Reserve(registry, out _));
        registry.Release(Assert.IsType<ZLinkUdpConnectTokenRegistry.Reservation>(retry));

        Assert.Equal(ZLinkUdpTokenValidation.Accepted, Reserve(registry, out var successful));
        var joined = Assert.IsType<ZLinkUdpConnectTokenRegistry.Reservation>(successful);
        registry.Commit(joined);
        registry.Release(joined);
        Assert.Equal(ZLinkUdpTokenValidation.Spent, Reserve(registry, out _));
    }

    [Theory]
    [InlineData(59, true)]
    [InlineData(60, true)]
    [InlineData(61, true)]
    [InlineData(62, false)]
    public void token_default_maximum_lifetime(int lifetimeSeconds, bool accepted)
    {
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, new TestClock(IssuedAt));

        var result = Reserve(
            registry,
            out var reservation,
            expiresAt: IssuedAt.AddSeconds(lifetimeSeconds)
        );

        Assert.Equal(
            accepted ? ZLinkUdpTokenValidation.Accepted : ZLinkUdpTokenValidation.InvalidOrExpired,
            result
        );
        Assert.Equal(accepted, reservation is not null);
    }

    [Theory]
    [InlineData(10, 10, true)]
    [InlineData(10, 11, true)]
    [InlineData(10, 12, false)]
    [InlineData(90, 61, true)]
    public void token_configured_maximum_lifetime(
        int maximumSeconds,
        int lifetimeSeconds,
        bool accepted
    )
    {
        var registry = new ZLinkUdpConnectTokenRegistry(
            Spot,
            StartedAt,
            new TestClock(IssuedAt),
            maximumLifetime: TimeSpan.FromSeconds(maximumSeconds)
        );

        var result = Reserve(
            registry,
            out var reservation,
            expiresAt: IssuedAt.AddSeconds(lifetimeSeconds)
        );

        Assert.Equal(
            accepted ? ZLinkUdpTokenValidation.Accepted : ZLinkUdpTokenValidation.InvalidOrExpired,
            result
        );
        Assert.Equal(accepted, reservation is not null);
        Assert.Equal(accepted ? 1 : 0, registry.Count);
    }

    [Theory]
    [InlineData(-1, true)]
    [InlineData(0, true)]
    [InlineData(1, true)]
    [InlineData(2, false)]
    public void independent_issuer_and_native_clocks_preserve_configured_lifetime(
        int clockDifferenceSeconds,
        bool accepted
    )
    {
        var clock = new TestClock { Now = IssuedAt };
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, clock);
        var result = Reserve(
            registry,
            out var reservation,
            expiresAt: IssuedAt.AddSeconds(60 + clockDifferenceSeconds)
        );

        Assert.Equal(
            accepted ? ZLinkUdpTokenValidation.Accepted : ZLinkUdpTokenValidation.InvalidOrExpired,
            result
        );
        Assert.Equal(accepted, reservation is not null);
    }

    [Theory]
    [InlineData(0, -1, true)]
    [InlineData(1, -1, true)]
    [InlineData(2, -1, true)]
    [InlineData(2, -2, true)]
    [InlineData(2, -3, false)]
    public void short_token_startup_allowance_accounts_for_independent_seconds(
        int observedLifetimeSeconds,
        int issuedOffsetSeconds,
        bool accepted
    )
    {
        var issued = StartedAt.AddSeconds(issuedOffsetSeconds);
        var clock = new TestClock { Now = StartedAt.AddSeconds(-2) };
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, clock);
        var result = Reserve(
            registry,
            out var reservation,
            issuedAt: issued,
            expiresAt: issued.AddSeconds(observedLifetimeSeconds)
        );

        Assert.Equal(
            accepted ? ZLinkUdpTokenValidation.Accepted : ZLinkUdpTokenValidation.InvalidOrExpired,
            result
        );
        Assert.Equal(accepted, reservation is not null);
    }

    [Fact]
    public void token_expiry()
    {
        var clock = new TestClock(IssuedAt);
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, clock);
        var expires = StartedAt.AddSeconds(30);
        var earlier = StartedAt.AddSeconds(15);
        var otherHash = SHA256.HashData("other token"u8);

        Assert.Equal(
            ZLinkUdpTokenValidation.Accepted,
            Reserve(registry, out var later, expiresAt: expires)
        );
        registry.Commit(Assert.IsType<ZLinkUdpConnectTokenRegistry.Reservation>(later));
        Assert.Equal(
            ZLinkUdpTokenValidation.Accepted,
            registry.TryReserve(otherHash, Client, Spot, IssuedAt, earlier, Client, out _)
        );
        Assert.Equal(2, registry.Count);

        clock.Now = earlier;
        Assert.Equal(1, registry.Prune());
        Assert.Equal(1, registry.Count);
        Assert.Equal(ZLinkUdpTokenValidation.Spent, Reserve(registry, out _, expiresAt: expires));
        Assert.Equal(
            ZLinkUdpTokenValidation.InvalidOrExpired,
            registry.TryReserve(otherHash, Client, Spot, IssuedAt, earlier, Client, out _)
        );

        clock.Now = expires;
        Assert.Equal(1, registry.Prune());
        Assert.Equal(0, registry.Count);
        Assert.Equal(
            ZLinkUdpTokenValidation.InvalidOrExpired,
            Reserve(registry, out var expired, expiresAt: expires)
        );
        Assert.Null(expired);
        Assert.Equal(0, registry.Prune());
    }

    [Fact]
    public void token_expiry_is_pruned_on_next_validation()
    {
        var clock = new TestClock(IssuedAt);
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, clock);
        var expires = IssuedAt.AddSeconds(60);

        Assert.Equal(
            ZLinkUdpTokenValidation.Accepted,
            Reserve(registry, out var reservation, expiresAt: expires)
        );
        registry.Commit(Assert.IsType<ZLinkUdpConnectTokenRegistry.Reservation>(reservation));
        Assert.Equal(1, registry.Count);

        clock.Now = expires;
        Assert.Equal(
            ZLinkUdpTokenValidation.InvalidOrExpired,
            Reserve(registry, out var expired, expiresAt: expires)
        );
        Assert.Null(expired);
        Assert.Equal(0, registry.Count);
    }

    [Fact]
    public void wrong_server()
    {
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, new TestClock(IssuedAt));
        var other = new ZLinkUdpConnectTokenRegistry(
            "127.0.0.1:4001",
            StartedAt,
            new TestClock(IssuedAt)
        );

        Assert.Equal(ZLinkUdpTokenValidation.WrongServer, Reserve(other, out var reservation));
        Assert.Null(reservation);
        Assert.Equal(ZLinkUdpTokenValidation.Accepted, Reserve(registry, out _));
    }

    [Theory]
    [InlineData(-6, 30, false)]
    [InlineData(-5, 30, true)]
    [InlineData(-4, 30, true)]
    [InlineData(0, 30, true)]
    [InlineData(-1, 30, true)]
    [InlineData(-4, 3, false)]
    [InlineData(-3, 3, true)]
    [InlineData(-2, 1, false)]
    [InlineData(-1, 1, true)]
    public void token_issued_before_server_start(int issuedOffset, int lifetime, bool accepted)
    {
        var issued = StartedAt.AddSeconds(issuedOffset);
        var clock = new TestClock { Now = issued };
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, clock);

        var result = Reserve(
            registry,
            out var reservation,
            issuedAt: issued,
            expiresAt: issued.AddSeconds(lifetime)
        );

        Assert.Equal(
            accepted ? ZLinkUdpTokenValidation.Accepted : ZLinkUdpTokenValidation.InvalidOrExpired,
            result
        );
        Assert.Equal(accepted, reservation is not null);
    }

    [Theory]
    [InlineData(5, true)]
    [InlineData(6, false)]
    public void token_issued_in_future_respects_startup_clock_allowance(
        int futureSeconds,
        bool accepted
    )
    {
        var now = IssuedAt;
        var issued = now.AddSeconds(futureSeconds);
        var expires = issued.AddSeconds(30);
        var clock = new TestClock { Now = now };
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, clock);

        var result = Reserve(registry, out var reservation, issuedAt: issued, expiresAt: expires);

        Assert.Equal(
            accepted ? ZLinkUdpTokenValidation.Accepted : ZLinkUdpTokenValidation.InvalidOrExpired,
            result
        );
        Assert.Equal(accepted, reservation is not null);
        Assert.Equal(accepted ? 1 : 0, registry.Count);
    }

    [Fact]
    public void token_invalid_hash()
    {
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, new TestClock(IssuedAt));

        Assert.Equal(
            ZLinkUdpTokenValidation.InvalidOrExpired,
            registry.TryReserve(
                Hash.AsSpan(1),
                Client,
                Spot,
                IssuedAt,
                StartedAt.AddSeconds(30),
                Client,
                out var reservation
            )
        );
        Assert.Null(reservation);
    }

    [Fact]
    public async Task token_concurrent_consumption()
    {
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, StartedAt, new TestClock(IssuedAt));
        using var start = new Barrier(2);

        (
            ZLinkUdpTokenValidation Result,
            ZLinkUdpConnectTokenRegistry.Reservation? Reservation
        ) TryJoin()
        {
            start.SignalAndWait();
            var result = Reserve(registry, out var reservation);
            return (result, reservation);
        }

        var results = await Task.WhenAll(Task.Run(TryJoin), Task.Run(TryJoin));

        var accepted = Assert.Single(
            results,
            attempt => attempt.Result == ZLinkUdpTokenValidation.Accepted
        );
        var rejected = Assert.Single(
            results,
            attempt => attempt.Result == ZLinkUdpTokenValidation.Spent
        );
        Assert.Null(rejected.Reservation);
        registry.Commit(
            Assert.IsType<ZLinkUdpConnectTokenRegistry.Reservation>(accepted.Reservation)
        );
        Assert.Equal(ZLinkUdpTokenValidation.Spent, Reserve(registry, out _));
    }

    [Fact]
    public void token_key_rotation()
    {
        var current = SHA256.HashData("current key"u8);
        var previous = SHA256.HashData("previous key"u8);
        var keys = new ZLinkUdpConnectTokenKeys(current, previous);
        var currentCopy = current.ToArray();
        var previousCopy = previous.ToArray();
        Array.Clear(current);
        Array.Clear(previous);

        Assert.True(keys.IssuanceKey.SequenceEqual(currentCopy));
        Assert.True(keys.Verify(key => key.SequenceEqual(currentCopy)));
        Assert.True(keys.Verify(key => key.SequenceEqual(previousCopy)));
        Assert.False(keys.Verify(key => key.SequenceEqual(Hash)));
        Assert.False(
            new ZLinkUdpConnectTokenKeys(currentCopy).Verify(key => key.SequenceEqual(previousCopy))
        );
    }

    [Fact]
    public void token_keys_are_redacted()
    {
        var current = Enumerable.Repeat((byte)'C', 32).ToArray();
        var previous = Enumerable.Repeat((byte)'P', 32).ToArray();
        var keys = new ZLinkUdpConnectTokenKeys(current, previous);
        var logger = new TestLogger();
        logger.LogInformation("Token keys {Keys}", keys);

        var badCurrent = Assert.Throws<ArgumentException>(() =>
            new ZLinkUdpConnectTokenKeys(current[..31], previous)
        );
        var badPrevious = Assert.Throws<ArgumentException>(() =>
            new ZLinkUdpConnectTokenKeys(current, previous[..31])
        );
        Assert.Equal("current", badCurrent.ParamName);
        Assert.Equal("previous", badPrevious.ParamName);
        Assert.Equal("ZLinkUdpConnectTokenKeys", keys.ToString());
        Assert.Equal("Token keys ZLinkUdpConnectTokenKeys", logger.Message);

        foreach (var key in new[] { current, previous, current[..31], previous[..31] })
        {
            var encodings = new[]
            {
                Convert.ToHexString(key),
                Convert.ToBase64String(key),
                System.Text.Encoding.ASCII.GetString(key),
            };
            foreach (var value in encodings)
            {
                Assert.DoesNotContain(
                    value,
                    badCurrent.ToString(),
                    StringComparison.OrdinalIgnoreCase
                );
                Assert.DoesNotContain(
                    value,
                    badPrevious.ToString(),
                    StringComparison.OrdinalIgnoreCase
                );
            }
        }
    }

    private static ZLinkUdpTokenValidation Reserve(
        ZLinkUdpConnectTokenRegistry registry,
        out ZLinkUdpConnectTokenRegistry.Reservation? reservation,
        ulong client = Client,
        DateTimeOffset? issuedAt = null,
        DateTimeOffset? expiresAt = null
    ) =>
        registry.TryReserve(
            Hash,
            Client,
            Spot,
            issuedAt ?? IssuedAt,
            expiresAt ?? StartedAt.AddSeconds(30),
            client,
            out reservation
        );

    private sealed class TestLogger : ILogger
    {
        public string? Message { get; private set; }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        ) => Message = formatter(state, exception);
    }
}
