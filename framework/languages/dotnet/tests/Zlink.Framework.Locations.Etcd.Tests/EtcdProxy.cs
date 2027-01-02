using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Etcdserverpb;
using Google.Protobuf;

namespace Zlink.Framework.Locations.Etcd.Tests;

internal sealed class EtcdProxy : IAsyncDisposable
{
    private readonly TcpListener listener;
    private readonly Func<CancellationToken, ValueTask<TcpClient>> acceptClient;
    private readonly CancellationTokenSource stop = new();
    private readonly List<Task> connections = [];
    private readonly Uri upstream;
    private readonly Task accepting;
    private readonly int? prefix;
    internal readonly Stopwatch Clock;
    internal readonly TaskCompletionSource<TimeSpan> Closed = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    internal readonly TaskCompletionSource<TimeSpan> Accepted = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    internal readonly TaskCompletionSource<TimeSpan> Ping = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    internal readonly TaskCompletionSource<TimeSpan> NextAccepted = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    internal readonly TaskCompletionSource<TimeSpan> NextRead = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    internal readonly TaskCompletionSource NextClosed = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    internal sealed class Session(TimeSpan accepted)
    {
        internal TimeSpan Accepted => accepted;
        internal TimeSpan Ready { get; set; }
    }

    internal readonly System.Collections.Concurrent.ConcurrentDictionary<string, Session> Reads =
        new();
    internal volatile bool Hold;
    internal TimeSpan LastDelivery => TimeSpan.FromTicks(Interlocked.Read(ref delivered));
    private long delivered;
    internal int Pings;
    internal int Writes;
    internal int Count;
    internal readonly ByteString Value = ByteString.CopyFrom(Guid.NewGuid().ToByteArray());
    internal readonly IPEndPoint Address;
    internal TimeSpan Available { get; }

    private readonly TaskCompletionSource next = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    internal void Resume() => next.TrySetResult();

    internal async Task ReleaseAsync()
    {
        using var filler = await listener.AcceptTcpClientAsync(stop.Token);
        Resume();
    }

    internal EtcdProxy(
        string endpoint,
        int? prefix = null,
        bool pause = false,
        int port = 0,
        Stopwatch? clock = null,
        Func<CancellationToken, ValueTask<TcpClient>>? acceptClient = null
    )
    {
        Clock = clock ?? Stopwatch.StartNew();
        upstream = new Uri(endpoint);
        this.prefix = prefix;
        listener = new(IPAddress.Loopback, port);
        listener.Start(0);
        this.acceptClient = acceptClient ?? (token => listener.AcceptTcpClientAsync(token));
        Available = Clock.Elapsed;
        if (!pause)
            Resume();
        Address = (IPEndPoint)listener.LocalEndpoint;
        accepting = Accept(stop.Token);
    }

    internal static bool IsExpectedCloseFailure(Exception error, bool stopRequested) =>
        stopRequested
        && error
            is OperationCanceledException
                or ObjectDisposedException
                or SocketException
                {
                    SocketErrorCode: SocketError.OperationAborted or SocketError.Interrupted,
                };

    private async Task Accept(CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await acceptClient(token);
            }
            catch (Exception error)
                when (IsExpectedCloseFailure(error, token.IsCancellationRequested))
            {
                return;
            }
            var session = new Session(Clock.Elapsed);
            var first = Interlocked.Increment(ref Count) == 1;
            (first ? Accepted : NextAccepted).TrySetResult(session.Accepted);
            connections.Add(Relay(client, first, session, token));
            if (first)
            {
                try
                {
                    await next.Task.WaitAsync(token);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    return;
                }
            }
        }
    }

    private async Task Relay(TcpClient client, bool first, Session session, CancellationToken token)
    {
        using (client)
        using (var server = new TcpClient())
        using (var pair = CancellationTokenSource.CreateLinkedTokenSource(token))
        {
            client.NoDelay = true;
            server.NoDelay = true;
            var channel = client.GetStream();
            await server.ConnectAsync(upstream.Host, upstream.Port, token);
            var source = server.GetStream();
            var requests = Requests(channel, source, first, session, pair.Token);
            var replies = Replies(source, channel, first, session, pair.Token);
            var completed = await Task.WhenAny(requests, replies);
            if (first && completed == requests && !token.IsCancellationRequested)
                Closed.TrySetResult(Clock.Elapsed);
            if (!first && completed == requests && !token.IsCancellationRequested)
                NextClosed.TrySetResult();
            await pair.CancelAsync();
            try
            {
                await Task.WhenAll(requests, replies);
            }
            catch (OperationCanceledException) when (pair.IsCancellationRequested) { }
        }
    }

    private async Task Replies(
        Stream source,
        Stream destination,
        bool first,
        Session session,
        CancellationToken token
    )
    {
        var buffer = new byte[16384];
        int? budget = first ? prefix : null;
        var settings = new byte[9];
        var received = 0;
        while (await source.ReadAsync(buffer, token) is > 0 and var n)
        {
            if (first && (Hold || Volatile.Read(ref Writes) > 0))
                continue;
            if (budget is int left)
            {
                n = Math.Min(n, left);
                if (n == 0)
                    continue;
                if (budget == prefix)
                    await Task.Delay(TimeSpan.FromSeconds(12.5), token);
                budget = left - n;
            }
            if (session.Ready == default)
            {
                if (received < settings.Length)
                    Array.Copy(
                        buffer,
                        0,
                        settings,
                        received,
                        Math.Min(n, settings.Length - received)
                    );
                received += n;
                if (
                    received
                    >= settings.Length + (BinaryPrimitives.ReadUInt32BigEndian(settings) >> 8)
                )
                    session.Ready = Clock.Elapsed;
            }
            await destination.WriteAsync(buffer.AsMemory(0, n), token);
            if (first)
                Interlocked.Exchange(ref delivered, Clock.Elapsed.Ticks);
        }
    }

    private async Task Requests(
        Stream source,
        Stream destination,
        bool first,
        Session session,
        CancellationToken token
    )
    {
        var preface = new byte[24];
        var header = new byte[9];
        var bodies = new Dictionary<int, MemoryStream>();
        try
        {
            await source.ReadExactlyAsync(preface, token);
            await destination.WriteAsync(preface, token);
            while (true)
            {
                await source.ReadExactlyAsync(header, token);
                var size = (int)(BinaryPrimitives.ReadUInt32BigEndian(header) >> 8);
                var body = new byte[size];
                await source.ReadExactlyAsync(body, token);
                var stream = BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(5));
                if (first && header[3] == 6 && header[4] == 0)
                {
                    Interlocked.Increment(ref Pings);
                    Ping.TrySetResult(Clock.Elapsed);
                }
                if (header[3] == 0 && size > 0)
                {
                    if (!bodies.TryGetValue(stream, out var data))
                        bodies[stream] = data = new();
                    data.Write(body);
                    // A unary gRPC message can finish before an empty END_STREAM frame.
                    if (
                        data.Length >= 5
                        && data.Length - 5
                            == BinaryPrimitives.ReadUInt32BigEndian(data.GetBuffer().AsSpan(1))
                    )
                    {
                        var txn = TxnRequest.Parser.ParseFrom(
                            data.GetBuffer(),
                            5,
                            (int)data.Length - 5
                        );
                        if (txn.Success.Any(op => op.RequestPut?.Value.Equals(Value) == true))
                            Interlocked.Increment(ref Writes);
                        if (txn.Success.Count == 3 && txn.Success[2].RequestRange is { } range)
                        {
                            var key = range.Key.ToStringUtf8().Split('\0').Last();
                            Reads[key] = session;
                            if (!first)
                                NextRead.TrySetResult(Clock.Elapsed);
                        }
                        bodies.Remove(stream);
                        data.Dispose();
                    }
                }
                if (first && Hold)
                    continue;
                await destination.WriteAsync(header, token);
                await destination.WriteAsync(body, token);
            }
        }
        catch (EndOfStreamException) { }
        catch (IOException e)
            when (e.InnerException
                    is SocketException { SocketErrorCode: SocketError.ConnectionReset }
            ) { }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await stop.CancelAsync();
            listener.Stop();
            await accepting;
            try
            {
                await Task.WhenAll(connections);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
        }
        finally
        {
            stop.Dispose();
        }
    }
}
