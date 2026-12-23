using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Configuration.Builders;

namespace Zlink.Framework.UnitTests;

public sealed class ConnectTokenVerificationTests
{
    [Fact]
    public void SessionExposesConnectTokenVerification()
    {
        Assert.NotNull(typeof(IZLinkSessionContext).GetProperty("ConnectTokens"));
    }

    [Fact]
    public void DisabledVerificationPreservesExistingRegistration()
    {
        var (registration, _) = Registration();
        ZLinkFrameworkRegistrationValidator.Validate(registration);
    }

    [Theory]
    [InlineData("missing_key")]
    [InlineData("short_key")]
    [InlineData("short_previous_key")]
    [InlineData("missing_protocol")]
    [InlineData("invalid_address")]
    [InlineData("scoped_address")]
    public void EnabledVerificationRejectsInvalidSettings(string failure)
    {
        var (registration, stream) = Registration();
        stream.ConnectTokenVerification = new ZLinkConnectTokenVerificationOptions(
            true,
            failure == "missing_key" ? null : new byte[failure == "short_key" ? 31 : 32],
            failure == "short_previous_key" ? new byte[31] : null,
            failure == "missing_protocol" ? null : 42,
            failure switch
            {
                "invalid_address" => "example.com:4000",
                "scoped_address" => "[fe80::1%1]:7000",
                _ => "127.0.0.1:4000",
            }
        );
        Assert.Throws<ZLinkConfigurationException>(() =>
            ZLinkFrameworkRegistrationValidator.Validate(registration)
        );
        Assert.DoesNotContain("System.Byte", stream.ConnectTokenVerification.ToString());
    }

    [Fact]
    public void EnabledVerificationAcceptsCanonicalSpotAddress()
    {
        var (registration, stream) = Registration();
        stream.ConnectTokenVerification = new ZLinkConnectTokenVerificationOptions(
            true,
            new byte[32],
            null,
            42,
            "127.0.0.1:4000"
        );
        ZLinkFrameworkRegistrationValidator.Validate(registration);
    }

    private static (
        ZLinkFrameworkRegistration Registration,
        IZLinkStreamNodeBuilder Stream
    ) Registration()
    {
        var registration = new ZLinkFrameworkRegistration();
        var stream = new ZLinkFrameworkOptionsBuilder(registration).AddStreamNode("token");
        stream.Bind(0).AddSession<EmptySession>();
        stream.AuthenticationPacketName = "Login";
        return (registration, stream);
    }

    private sealed class EmptySession(IZLinkSessionContext context) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }
}
