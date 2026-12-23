using System.Runtime.InteropServices;
using System.Security.Cryptography;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed partial class UdpConnectTokenIssuerTests
{
    private const string Spot = "127.0.0.1:4000";
    private const ulong Protocol = 0x11223344556677;
    private const ulong Client = 42;
    private const uint Lifetime = 60;
    private static readonly DateTimeOffset IssuedAt = DateTimeOffset.FromUnixTimeSeconds(
        1_700_000_123
    );
    private static readonly byte[] Key = "test-only UDP issuer fixture key"u8.ToArray();
    private static readonly Lazy<ReadUserData> NativeReader = new(LoadNative);

    [Fact]
    [Trait("native", "true")]
    public void 네이티브_필요()
    {
        _ = NativeReader.Value;
    }

    // Core issuer accepts 1–60 seconds (core/connect-token/include/zlink_udp_issuer.h:30,45–48;
    // core/doc/spec/core/socket/08-stream.ko.md:142–145 identifies the owning UDP spec).
    [Theory]
    [InlineData(0, 1, Spot)]
    [InlineData(246, 60, "[::1]:4000")]
    [Trait("native", "true")]
    public void issues_netcode_token_at_supported_boundaries(
        int applicationLength,
        uint lifetime,
        string spot
    )
    {
        _ = NativeReader.Value;

        var token = Issue(new byte[applicationLength], lifetime, spot);

        Assert.Equal(2048, token.Length);
        Assert.Equal((byte)'N', token[0]);
    }

    [Fact]
    [Trait("native", "true")]
    public void registry_uses_the_authenticated_user_data_timestamp_and_releases_a_failed_reservation()
    {
        var read = NativeReader.Value;
        var application = "application data"u8.ToArray();
        var token = Issue(application);
        var userData = new byte[ZLinkUdpTokenUserData.Length];

        Assert.Equal(1, read(token, Key, userData));
        Assert.True(
            ZLinkUdpTokenUserData.TryParse(userData, out var issuedAt, out var parsedApplication)
        );
        Assert.Equal(IssuedAt, issuedAt);
        Assert.Equal(application, parsedApplication.ToArray());

        var digest = SHA256.HashData(token);
        var expiresAt = IssuedAt.AddSeconds(Lifetime);
        var registry = new ZLinkUdpConnectTokenRegistry(Spot, IssuedAt, new TestClock(IssuedAt));
        var rejected = registry.TryReserve(
            digest,
            Client,
            Spot,
            issuedAt.AddSeconds(-6),
            expiresAt,
            Client,
            out _
        );
        Assert.Equal(ZLinkUdpTokenValidation.InvalidOrExpired, rejected);

        Assert.Equal(
            ZLinkUdpTokenValidation.Accepted,
            registry.TryReserve(digest, Client, Spot, issuedAt, expiresAt, Client, out var pending)
        );
        var reservation = Assert.IsType<ZLinkUdpConnectTokenRegistry.Reservation>(pending);
        Assert.Throws<InvalidOperationException>(
            (Action)(
                () =>
                {
                    try
                    {
                        throw new InvalidOperationException("Simulated admission failure.");
                    }
                    finally
                    {
                        registry.Release(reservation);
                    }
                }
            )
        );
        Assert.Equal(0, registry.Count);

        Assert.Equal(
            ZLinkUdpTokenValidation.Accepted,
            registry.TryReserve(digest, Client, Spot, issuedAt, expiresAt, Client, out var retry)
        );
        var accepted = Assert.IsType<ZLinkUdpConnectTokenRegistry.Reservation>(retry);
        try
        {
            registry.Commit(accepted);
        }
        finally
        {
            registry.Release(accepted);
        }

        Assert.Equal(
            ZLinkUdpTokenValidation.Spent,
            registry.TryReserve(digest, Client, Spot, issuedAt, expiresAt, Client, out _)
        );
    }

    [Theory]
    [InlineData(0)]
    [InlineData(61)]
    [Trait("native", "true")]
    public void rejects_invalid_lifetime(uint lifetime)
    {
        _ = NativeReader.Value;
        Assert.Throws<ArgumentOutOfRangeException>("lifetimeSeconds", () => Issue([], lifetime));
    }

    [Theory]
    [InlineData("")]
    [InlineData("localhost:4000")]
    [InlineData("127.0.0.1:0")]
    [InlineData("127.0.0.1:65536")]
    [InlineData("::1:4000")]
    [InlineData("127.0.0.1:4000\0ignored")]
    [Trait("native", "true")]
    public void rejects_invalid_address(string spot)
    {
        _ = NativeReader.Value;
        Assert.Throws<ArgumentException>("spotAddress", () => Issue([], spot: spot));
    }

    [Fact]
    [Trait("native", "true")]
    public void rejects_application_data_over_the_limit()
    {
        Assert.Throws<ArgumentOutOfRangeException>("application", () => Issue(new byte[247]));
    }

    [Fact]
    public void rejects_invalid_key_length()
    {
        Assert.Throws<ArgumentException>(
            "current",
            () => new ZLinkUdpConnectTokenKeys(Key.AsSpan(1))
        );
    }

    [Fact]
    [Trait("native", "true")]
    public void rejects_a_clock_before_the_unix_epoch()
    {
        var clock = new TestClock(DateTimeOffset.UnixEpoch.AddTicks(-1));
        Assert.Throws<InvalidOperationException>(() =>
            ZLinkUdpConnectTokenIssuer.Issue(
                new ZLinkUdpConnectTokenKeys(Key),
                Protocol,
                Client,
                Spot,
                [],
                Lifetime,
                clock
            )
        );
    }

    [Fact]
    [Trait("native", "true")]
    public void native_error_message_does_not_include_key_or_token_bytes()
    {
        _ = NativeReader.Value;
        var token = Issue([]);
        var encodedKey = Convert.ToBase64String(Key);
        var encodedTokenPrefix = Convert.ToHexString(token.AsSpan(0, 16));
        var error = Assert.Throws<ArgumentException>(() =>
            Issue([], spot: $"{encodedKey}:{encodedTokenPrefix}")
        );

        Assert.DoesNotContain(encodedKey, error.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(
            encodedTokenPrefix,
            error.Message,
            StringComparison.OrdinalIgnoreCase
        );
        Assert.DoesNotContain(
            Convert.ToHexString(Key),
            error.Message,
            StringComparison.OrdinalIgnoreCase
        );
        Assert.DoesNotContain(
            Convert.ToBase64String(token),
            error.Message,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain(
            "test-only UDP issuer fixture key",
            error.Message,
            StringComparison.Ordinal
        );
        Assert.DoesNotContain("NETCODE", error.Message, StringComparison.Ordinal);
    }

    private static byte[] Issue(
        ReadOnlySpan<byte> application,
        uint lifetime = Lifetime,
        string spot = Spot
    ) =>
        ZLinkUdpConnectTokenIssuer.Issue(
            new ZLinkUdpConnectTokenKeys(Key),
            Protocol,
            Client,
            spot,
            application,
            lifetime,
            new TestClock(IssuedAt)
        );

    private static ReadUserData LoadNative()
    {
        _ = NativeIssuerTestLibrary.RequiredDirectory();
        return Marshal.GetDelegateForFunctionPointer<ReadUserData>(
            NativeIssuerTestLibrary.ReaderExport("read_fixture_user_data")
        );
    }

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate int ReadUserData(byte[] token, byte[] key, [Out] byte[] userData);
}
