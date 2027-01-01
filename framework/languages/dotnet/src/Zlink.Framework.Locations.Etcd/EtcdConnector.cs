using System.Net;
using System.Net.Sockets;

namespace Zlink.Framework.Locations.Etcd;

internal sealed class EtcdConnector(TimeProvider? clock = null) : DelegatingHandler
{
    private readonly TimeProvider clock = clock ?? TimeProvider.System;
    internal static readonly TimeSpan Interval = TimeSpan.FromSeconds(1);
    internal static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(3);

    // A refusal counts the dial toward the interval. Cancellation and closure
    // start a fresh interval when the endpoint schedules its next attempt.
    internal static long RetryOrigin(Exception? failure, long started, long now) =>
        failure is SocketException ? started : now;

    internal static TimeSpan RetryDelay(long origin, long now, TimeProvider? provider = null)
    {
        var elapsed = (provider ?? TimeProvider.System).GetElapsedTime(origin, now);
        return elapsed >= Interval ? TimeSpan.Zero : Interval - elapsed;
    }

    private static readonly HttpRequestOptionsKey<EtcdConnection> Connection = new(
        nameof(EtcdConnection)
    );
    private static readonly HttpRequestOptionsKey<CancellationToken> RequestCancellation = new(
        nameof(RequestCancellation)
    );
    private readonly CancellationTokenSource stopping = new();
    private readonly Dictionary<DnsEndPoint, Attempt> pending = [];

    // The endpoint owns its next attempt until one caller takes the connected socket.
    private sealed class Attempt
    {
        internal Task<EtcdConnection?> Result { get; set; } = null!;
        internal CancellationTokenSource? Dialing;
        internal int Waiters;
    }

    // HTTP/2 pool connection attempts can outlive the request that started them.
    protected override Task<HttpResponseMessage> SendAsync(
        HttpRequestMessage request,
        CancellationToken cancellationToken
    )
    {
        request.Options.Set(RequestCancellation, cancellationToken);
        return base.SendAsync(request, cancellationToken);
    }

    internal async ValueTask<Stream> Connect(
        SocketsHttpConnectionContext context,
        CancellationToken poolCancellation
    )
    {
        context.InitialRequestMessage.Options.TryGetValue(RequestCancellation, out var request);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(
            poolCancellation,
            request
        );
        var cancellation = linked.Token;
        var address = context.DnsEndPoint;
        while (true)
        {
            Attempt attempt;
            lock (pending)
            {
                cancellation.ThrowIfCancellationRequested();
                ObjectDisposedException.ThrowIf(stopping.IsCancellationRequested, this);
                if (!pending.TryGetValue(address, out attempt!))
                    attempt = Start(address, null);
                attempt.Waiters++;
            }
            EtcdConnection connection;
            try
            {
                connection =
                    await attempt.Result.WaitAsync(cancellation).ConfigureAwait(false)
                    ?? throw new IOException("The etcd endpoint is unavailable.");
            }
            finally
            {
                lock (pending)
                {
                    if (--attempt.Waiters == 0 && cancellation.IsCancellationRequested)
                        attempt.Dialing?.Cancel();
                }
            }
            lock (pending)
            {
                cancellation.ThrowIfCancellationRequested();
                if (connection.Closed || stopping.IsCancellationRequested)
                    throw new IOException("The etcd connection is closed.");
                if (!pending.TryGetValue(address, out var current) || current != attempt)
                    continue;
                pending.Remove(address);
            }
            context.InitialRequestMessage.Options.Set(Connection, connection);
            return connection;
        }
    }

    internal static ValueTask<Stream> Filter(
        SocketsHttpPlaintextStreamFilterContext context,
        CancellationToken cancellation
    )
    {
        if (
            context.NegotiatedHttpVersion != HttpVersion.Version20
            || !context.InitialRequestMessage.Options.TryGetValue(Connection, out var connection)
        )
            throw new IOException("The etcd endpoint requires HTTP/2.");
        return new ValueTask<Stream>(new EtcdHttp2Stream(context.PlaintextStream, connection));
    }

    private Attempt Start(DnsEndPoint address, long? retryFrom)
    {
        var attempt = new Attempt();
        pending[address] = attempt;
        attempt.Result = Dial(address, attempt, retryFrom);
        return attempt;
    }

    private async Task<EtcdConnection?> Dial(DnsEndPoint address, Attempt attempt, long? retryFrom)
    {
        var token = stopping.Token;
        long started = 0;
        try
        {
            if (retryFrom is long previous)
            {
                var remaining = RetryDelay(previous, clock.GetTimestamp(), clock);
                if (remaining > TimeSpan.Zero)
                    await Task.Delay(remaining, clock, token).ConfigureAwait(false);
            }
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
            // A scheduled reconnect belongs to the endpoint, even between requests.
            if (retryFrom is null)
                attempt.Dialing = timeout;
            started = clock.GetTimestamp();
            timeout.CancelAfter(ConnectTimeout);
            var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
            try
            {
                await socket.ConnectAsync(address, timeout.Token).ConfigureAwait(false);
                return new EtcdConnection(
                    socket,
                    token,
                    idle => Reconnect(address, attempt, canceled: idle, closed: true),
                    clock
                );
            }
            catch
            {
                socket.Dispose();
                throw;
            }
            finally
            {
                lock (pending)
                    attempt.Dialing = null;
            }
        }
        catch (Exception error) when (error is SocketException or OperationCanceledException)
        {
            Reconnect(
                address,
                attempt,
                error,
                started,
                error is OperationCanceledException && retryFrom is null
            );
            return null;
        }
    }

    private void Reconnect(
        DnsEndPoint address,
        Attempt attempt,
        Exception? failure = null,
        long started = 0,
        bool canceled = false,
        bool closed = false
    )
    {
        lock (pending)
        {
            if (stopping.IsCancellationRequested)
                return;
            var unclaimed = pending.TryGetValue(address, out var current);
            if (unclaimed && current != attempt)
                return;
            if ((canceled || (closed && unclaimed)) && attempt.Waiters == 0)
                pending.Remove(address);
            else
                Start(address, RetryOrigin(failure, started, clock.GetTimestamp()));
        }
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing && !stopping.IsCancellationRequested)
        {
            stopping.Cancel();
            lock (pending)
                pending.Clear();
            stopping.Dispose();
        }
        base.Dispose(disposing);
    }
}
