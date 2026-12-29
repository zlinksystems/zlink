/* SPDX-License-Identifier: Apache-2.0 */

using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace Zlink.HttpClient.UnitTests;

/// <summary>
///     Raw-socket server that reads one request head, optionally writes a fixed response head,
///     then holds the connection open without completing the exchange. With a null response head
///     it never answers at all, which stalls the peer's connect, TLS handshake, or proxy CONNECT
///     stage instead of its body-read stage.
/// </summary>
internal sealed class StalledRawServer : IDisposable
{
    private readonly CancellationTokenSource _cts = new();
    private readonly ConcurrentBag<TcpClient> _clients = new();
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly byte[]? _responseHead;

    public StalledRawServer(byte[]? responseHead)
    {
        _responseHead = responseHead;
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _ = AcceptLoopAsync();
    }

    public int Port { get; }

    public string BaseUrl => $"http://127.0.0.1:{Port}";

    public void Dispose()
    {
        _cts.Cancel();
        try
        {
            _listener.Stop();
        }
        catch
        {
            // already stopped
        }

        foreach (var client in _clients)
        {
            client.Dispose();
        }

        _cts.Dispose();
    }

    private async Task AcceptLoopAsync()
    {
        while (!_cts.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await _listener.AcceptTcpClientAsync(_cts.Token).ConfigureAwait(false);
            }
            catch
            {
                return;
            }

            _clients.Add(client);
            _ = Task.Run(() => HoldAsync(client));
        }
    }

    private async Task HoldAsync(TcpClient client)
    {
        try
        {
            using (client)
            {
                var stream = client.GetStream();
                var buffer = new byte[4096];
                var received = new StringBuilder();
                while (!received.ToString().Contains("\r\n\r\n", StringComparison.Ordinal))
                {
                    var read = await stream.ReadAsync(buffer, _cts.Token).ConfigureAwait(false);
                    if (read == 0)
                    {
                        return;
                    }

                    received.Append(Encoding.ASCII.GetString(buffer, 0, read));
                }

                if (_responseHead is not null)
                {
                    await stream.WriteAsync(_responseHead, _cts.Token).ConfigureAwait(false);
                    await stream.FlushAsync(_cts.Token).ConfigureAwait(false);
                }

                await Task.Delay(Timeout.InfiniteTimeSpan, _cts.Token).ConfigureAwait(false);
            }
        }
        catch
        {
            // The client deadlines out or the server is disposed; either way the hold ends.
        }
    }
}
