using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Configuration;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class BackendSocketOptionsMapperTests
{
    [Fact]
    public void Apply_PreservesUnconfiguredHighWaterMarks()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var socket = context.CreateDealerSocket();
        socket.Options.SendHighWaterMark = 12345;
        socket.Options.ReceiveHighWaterMark = 23456;

        ZLinkBackendSocketOptionsMapper.Apply(socket.Options, new ZLinkSocketConfig());

        Assert.Equal(12345UL, socket.Options.SendHighWaterMark);
        Assert.Equal(23456UL, socket.Options.ReceiveHighWaterMark);
    }

    [Fact]
    public void Apply_PassesExplicitUnlimitedHighWaterMarks()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var socket = context.CreateDealerSocket();
        socket.Options.SendHighWaterMark = 12345;
        socket.Options.ReceiveHighWaterMark = 23456;

        ZLinkBackendSocketOptionsMapper.Apply(
            socket.Options,
            new ZLinkSocketConfig { SendHighWaterMark = 0, ReceiveHighWaterMark = 0 }
        );

        Assert.Equal(0UL, socket.Options.SendHighWaterMark);
        Assert.Equal(0UL, socket.Options.ReceiveHighWaterMark);
    }

    [Fact]
    public void Apply_LeavesExistingValues_WhenBooleanOptionsAreNotSet()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var socket = context.CreateDealerSocket();
        socket.Options.IPv6 = true;
        socket.Options.TcpNoDelay = true;
        socket.Options.Immediate = true;

        ZLinkBackendSocketOptionsMapper.Apply(socket.Options, new ZLinkSocketConfig());

        Assert.True(socket.Options.IPv6);
        Assert.True(socket.Options.TcpNoDelay);
        Assert.True(socket.Options.Immediate);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Apply_AppliesExplicitBooleanOptions(bool value)
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var socket = context.CreateDealerSocket();

        ZLinkBackendSocketOptionsMapper.Apply(
            socket.Options,
            new ZLinkSocketConfig
            {
                IPv6 = value,
                TcpNoDelay = value,
                Immediate = value,
            }
        );

        Assert.Equal(value, socket.Options.IPv6);
        Assert.Equal(value, socket.Options.TcpNoDelay);
        Assert.Equal(value, socket.Options.Immediate);
    }

    [Fact]
    public void Apply_MapsZeroMaxMessageSizeToCoreUnlimited()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var socket = context.CreateDealerSocket();
        socket.Options.MaxMessageSize = 4096;

        ZLinkBackendSocketOptionsMapper.Apply(socket.Options, new ZLinkSocketConfig(0));

        Assert.Equal(-1L, socket.Options.MaxMessageSize);
    }

    [Fact]
    public void Apply_AppliesPositiveMaxMessageSize()
    {
        using var context = Systems.Zlink.Zlink.CreateContext();
        using var socket = context.CreateDealerSocket();

        ZLinkBackendSocketOptionsMapper.Apply(socket.Options, new ZLinkSocketConfig(8192));

        Assert.Equal(8192L, socket.Options.MaxMessageSize);
    }
}
