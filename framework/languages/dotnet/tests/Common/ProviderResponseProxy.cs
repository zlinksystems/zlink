using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace Zlink.Framework.Tests;

internal sealed class ProviderResponseProxy : IAsyncDisposable
{
    internal static ReadOnlySpan<byte> WriteMarker => "zlink-provider-contract-pending-write"u8;
    internal const string HeldReadKey = "held-read";

    private readonly TcpListener listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource acceptStopped = new();
    private readonly CancellationTokenSource forwardingStopped = new();
    private readonly ConcurrentDictionary<TcpClient, byte> connections = new();
    private readonly List<Task> pumps = [];
    private readonly Task accepting;
    private readonly byte[]? commitResponse;
    private readonly byte[] readRequest;
    private readonly byte[]? readResponse;
    private readonly byte[]? releaseRequest;
    private readonly TaskCompletionSource held = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private readonly TaskCompletionSource released = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private Hold? hold;

    internal ProviderResponseProxy(
        string host,
        int port,
        byte[]? commitResponse = null,
        byte[]? readRequest = null,
        byte[]? readResponse = null,
        byte[]? releaseRequest = null
    )
    {
        this.commitResponse = commitResponse;
        this.readRequest = readRequest ?? System.Text.Encoding.UTF8.GetBytes(HeldReadKey);
        this.readResponse = readResponse;
        this.releaseRequest = releaseRequest;
        listener.Start();
        Port = ((IPEndPoint)listener.LocalEndpoint).Port;
        accepting = AcceptAsync(host, port);
    }

    internal int Port { get; }
    internal Task ResponseHeld => held.Task;
    internal bool HoldPending => Volatile.Read(ref hold) is not null;

    internal void HoldReadResponse() =>
        Volatile.Write(
            ref hold,
            readResponse is null
                ? new(readRequest, FromServer: false)
                : new(readResponse, FromServer: true)
        );

    internal void HoldReadRequest() =>
        Volatile.Write(ref hold, new(readRequest, FromServer: false));

    internal void HoldWriteResponse() =>
        Volatile.Write(
            ref hold,
            commitResponse is null
                ? new(WriteMarker.ToArray(), FromServer: false)
                : new(commitResponse, FromServer: true)
        );

    internal void Release() => released.TrySetResult();

    internal async Task WaitForConnectionsClosedAsync()
    {
        await StopAcceptingAsync();
        await Task.WhenAll(pumps);
    }

    internal void Disconnect()
    {
        foreach (var connection in connections.Keys)
            connection.Dispose();
    }

    private async Task AcceptAsync(string host, int port)
    {
        try
        {
            while (!acceptStopped.IsCancellationRequested)
            {
                var client = await listener.AcceptTcpClientAsync(acceptStopped.Token);
                pumps.Add(ForwardAsync(client, host, port));
            }
        }
        catch (OperationCanceledException) when (acceptStopped.IsCancellationRequested) { }
        finally
        {
            listener.Stop();
        }
    }

    private async Task ForwardAsync(TcpClient client, string host, int port)
    {
        using (client)
        using (var server = new TcpClient())
        using (
            var closed = CancellationTokenSource.CreateLinkedTokenSource(forwardingStopped.Token)
        )
        {
            connections.TryAdd(client, 0);
            try
            {
                await server.ConnectAsync(host, port, forwardingStopped.Token);
                client.NoDelay = server.NoDelay = true;
                var link = new Link();
                var request = PumpAsync(
                    client.GetStream(),
                    server.GetStream(),
                    false,
                    link,
                    closed.Token
                );
                var response = PumpAsync(
                    server.GetStream(),
                    client.GetStream(),
                    true,
                    link,
                    closed.Token
                );
                await Task.WhenAny(request, response);
                closed.Cancel();
                await Task.WhenAll(request, response);
            }
            catch (Exception error)
                when (error
                        is IOException
                            or SocketException
                            or OperationCanceledException
                            or ObjectDisposedException
                ) { }
            finally
            {
                connections.TryRemove(client, out _);
            }
        }
    }

    private async Task PumpAsync(
        NetworkStream input,
        NetworkStream output,
        bool fromServer,
        Link link,
        CancellationToken token
    )
    {
        var markerBytes = Math.Max(
            Math.Max(readRequest.Length, commitResponse?.Length ?? 0),
            Math.Max(
                WriteMarker.Length,
                Math.Max(readResponse?.Length ?? 0, releaseRequest?.Length ?? 0)
            )
        );
        var buffer = new byte[16 * 1024 + markerBytes];
        var tail = 0;
        while (true)
        {
            var count = await input.ReadAsync(buffer.AsMemory(tail), token);
            if (count == 0)
                return;

            if (
                !fromServer
                && releaseRequest is not null
                && buffer.AsSpan(0, tail + count).IndexOf(releaseRequest) >= 0
            )
                Release();

            var current = Volatile.Read(ref hold);
            var prefixLength = 0;
            if (current is not null && current.FromServer == fromServer)
            {
                var searchStart = Math.Max(0, tail - current.Marker.Length + 1);
                var markerOffset = buffer
                    .AsSpan(searchStart, tail + count - searchStart)
                    .IndexOf(current.Marker);
                if (
                    markerOffset >= 0
                    && ReferenceEquals(
                        Interlocked.CompareExchange(ref hold, null, current),
                        current
                    )
                )
                {
                    Volatile.Write(ref link.Holding, true);
                    if (fromServer)
                        prefixLength = Math.Max(0, searchStart + markerOffset - tail);
                }
            }

            if (fromServer && Volatile.Read(ref link.Holding))
            {
                // Forward any earlier response frames before withholding the matching frame.
                if (prefixLength > 0)
                    await output.WriteAsync(buffer.AsMemory(tail, prefixLength), token);
                held.TrySetResult();
                await released.Task.WaitAsync(token);
            }

            await output.WriteAsync(
                buffer.AsMemory(tail + prefixLength, count - prefixLength),
                token
            );
            // Preserve enough bytes to recognize a marker split across TCP reads.
            var bytesToKeep = Math.Min(tail + count, markerBytes - 1);
            buffer.AsSpan(tail + count - bytesToKeep, bytesToKeep).CopyTo(buffer);
            tail = bytesToKeep;
        }
    }

    private async Task StopAcceptingAsync()
    {
        await acceptStopped.CancelAsync();
        await accepting;
    }

    public async ValueTask DisposeAsync()
    {
        await StopAcceptingAsync();
        await forwardingStopped.CancelAsync();
        await Task.WhenAll(pumps);
        forwardingStopped.Dispose();
        acceptStopped.Dispose();
    }

    private sealed record Hold(byte[] Marker, bool FromServer);

    private sealed class Link
    {
        internal bool Holding;
    }
}
