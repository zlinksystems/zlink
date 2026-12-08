using System.Security.Cryptography;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed class UdpTokenUserDataTests
{
    private static readonly DateTimeOffset StartedAt = DateTimeOffset.UnixEpoch.AddMinutes(1);

    [Theory]
    [InlineData(0)]
    [InlineData(246)]
    public void build_and_parse_round_trip(int applicationLength)
    {
        var issuedAt = DateTimeOffset.FromUnixTimeSeconds(1_700_000_123);
        var application = Enumerable
            .Range(0, applicationLength)
            .Select(static value => (byte)value)
            .ToArray();

        var data = ZLinkUdpTokenUserData.Build(issuedAt, application);

        Assert.True(
            ZLinkUdpTokenUserData.TryParse(data, out var parsedIssuedAt, out var parsedApplication)
        );
        Assert.Equal(issuedAt, parsedIssuedAt);
        Assert.Equal(application, parsedApplication.ToArray());
    }

    [Fact]
    public void build_rejects_application_over_limit() =>
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkUdpTokenUserData.Build(DateTimeOffset.UnixEpoch, new byte[247])
        );

    [Theory]
    [InlineData(255)]
    [InlineData(257)]
    public void parse_rejects_non_256_byte_data(int length) =>
        Assert.False(ZLinkUdpTokenUserData.TryParse(new byte[length], out _, out _));

    [Fact]
    public void parse_rejects_application_length_over_limit()
    {
        var data = ZLinkUdpTokenUserData.Build(DateTimeOffset.UnixEpoch, ReadOnlySpan<byte>.Empty);
        data[8] = 0xF7;
        data[9] = 0;
        Assert.False(ZLinkUdpTokenUserData.TryParse(data, out _, out _));
    }

    [Fact]
    public void parse_rejects_nonzero_padding()
    {
        var data = ZLinkUdpTokenUserData.Build(DateTimeOffset.UnixEpoch, new byte[] { 1 });
        data[^1] = 1;
        Assert.False(ZLinkUdpTokenUserData.TryParse(data, out _, out _));
    }

    [Fact]
    public void parse_rejects_timestamp_outside_datetimeoffset_range()
    {
        var data = new byte[256];
        Array.Fill(data, (byte)0xFF, 0, 8);
        Assert.False(ZLinkUdpTokenUserData.TryParse(data, out _, out _));
    }

    [Fact]
    public void encoding_uses_fixed_little_endian_layout()
    {
        var data = ZLinkUdpTokenUserData.Build(
            DateTimeOffset.FromUnixTimeSeconds(0x0000000001020304),
            new byte[] { 0xA1, 0xB2 }
        );

        Assert.Equal(new byte[] { 4, 3, 2, 1, 0, 0, 0, 0, 2, 0, 0xA1, 0xB2, 0, 0 }, data[..14]);
    }

    [Theory]
    [InlineData(-11, false)]
    [InlineData(-5, true)]
    [InlineData(6, false)]
    public void registry_validates_authenticated_user_data_timestamp(
        int issuedOffset,
        bool accepted
    )
    {
        var now = StartedAt.AddSeconds(5);
        var issuedAt = now.AddSeconds(issuedOffset);
        var userData = ZLinkUdpTokenUserData.Build(issuedAt, ReadOnlySpan<byte>.Empty);
        Assert.True(ZLinkUdpTokenUserData.TryParse(userData, out var authenticatedIssuedAt, out _));
        var clock = new TestClock(now);
        var registry = new ZLinkUdpConnectTokenRegistry("127.0.0.1:4000", StartedAt, clock);

        var result = registry.TryReserve(
            SHA256.HashData("token"u8),
            42,
            "127.0.0.1:4000",
            authenticatedIssuedAt,
            now.AddSeconds(30),
            42,
            out var reservation
        );

        Assert.Equal(
            accepted ? ZLinkUdpTokenValidation.Accepted : ZLinkUdpTokenValidation.InvalidOrExpired,
            result
        );
        Assert.Equal(accepted, reservation is not null);
    }
}
