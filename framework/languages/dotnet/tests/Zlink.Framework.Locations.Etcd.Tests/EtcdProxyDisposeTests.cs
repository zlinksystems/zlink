using System.Net.Sockets;
using Xunit;

namespace Zlink.Framework.Locations.Etcd.Tests;

public sealed class EtcdProxyDisposeTests
{
    private const string DummyUpstream = "http://127.0.0.1:2379";

    [Theory]
    [InlineData(SocketError.OperationAborted)]
    [InlineData(SocketError.Interrupted)]
    public async Task DisposeAsync_ignores_close_socket_error_after_stop_is_requested(
        SocketError errorCode
    )
    {
        var waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var proxy = new EtcdProxy(
            DummyUpstream,
            acceptClient: async token =>
            {
                waiting.TrySetResult();
                var canceled = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                using var registration = token.Register(() => canceled.TrySetResult());
                await canceled.Task;
                throw new SocketException((int)errorCode);
            }
        );

        await waiting.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await proxy.DisposeAsync();
    }

    [Fact]
    public async Task DisposeAsync_ignores_ObjectDisposedException_after_stop_is_requested()
    {
        var waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var proxy = new EtcdProxy(
            DummyUpstream,
            acceptClient: async token =>
            {
                waiting.TrySetResult();
                var canceled = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                using var registration = token.Register(() => canceled.TrySetResult());
                await canceled.Task;
                throw new ObjectDisposedException(nameof(Socket));
            }
        );

        await waiting.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await proxy.DisposeAsync();
    }

    [Fact]
    public async Task DisposeAsync_propagates_OperationAborted_raised_before_stop_is_requested()
    {
        var thrown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var proxy = new EtcdProxy(
            DummyUpstream,
            acceptClient: _ =>
            {
                thrown.TrySetResult();
                return ValueTask.FromException<TcpClient>(
                    new SocketException((int)SocketError.OperationAborted)
                );
            }
        );

        await thrown.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var error = await Assert.ThrowsAsync<SocketException>(async () =>
            await proxy.DisposeAsync()
        );
        Assert.Equal(SocketError.OperationAborted, error.SocketErrorCode);
    }

    [Theory]
    [InlineData(SocketError.NetworkDown)]
    [InlineData(SocketError.ConnectionReset)]
    public async Task DisposeAsync_propagates_other_socket_errors_even_after_stop_is_requested(
        SocketError errorCode
    )
    {
        var waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var proxy = new EtcdProxy(
            DummyUpstream,
            acceptClient: async token =>
            {
                waiting.TrySetResult();
                var canceled = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                using var registration = token.Register(() => canceled.TrySetResult());
                await canceled.Task;
                throw new SocketException((int)errorCode);
            }
        );

        await waiting.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var error = await Assert.ThrowsAsync<SocketException>(async () =>
            await proxy.DisposeAsync()
        );
        Assert.Equal(errorCode, error.SocketErrorCode);
    }
}
