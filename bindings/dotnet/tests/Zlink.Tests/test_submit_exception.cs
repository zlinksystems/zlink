using Xunit;

namespace Systems.Zlink.Tests;

public sealed class test_submit_exception
{
    [Fact]
    public void invalid_argument_with_message_size_errno_is_message_too_large()
    {
        var error = new ZlinkSubmitException(
            ZlinkSubmitException.ErrorCode.InvalidArgument, ErrorCode.EMsgSize);

        Assert.True(error.IsMessageTooLarge);
    }

    [Fact]
    public void invalid_argument_with_other_errno_is_not_message_too_large()
    {
        var error = new ZlinkSubmitException(
            ZlinkSubmitException.ErrorCode.InvalidArgument, ErrorCode.EInval);

        Assert.False(error.IsMessageTooLarge);
    }

    [Fact]
    public void other_result_with_message_size_errno_is_not_message_too_large()
    {
        var error = new ZlinkSubmitException(
            ZlinkSubmitException.ErrorCode.InternalError, ErrorCode.EMsgSize);

        Assert.False(error.IsMessageTooLarge);
    }
}
