using System.Buffers.Binary;

namespace Zlink.Framework.Locations.Etcd;

internal sealed class EtcdHttp2Stream(Stream inner, EtcdConnection connection) : Stream
{
    // The filter sees HTTP/2 frames on both cleartext and TLS connections.
    private const byte Data = 0,
        Headers = 1,
        Reset = 3,
        Settings = 4,
        Ping = 6,
        GoAway = 7,
        Continuation = 9;
    private const byte EndStream = 1,
        Ack = 1,
        EndHeaders = 4;
    private static readonly byte[] Probe =
    [
        0,
        0,
        8,
        Ping,
        0,
        0,
        0,
        0,
        0,
        0x45,
        0x74,
        0x63,
        0x64,
        0x50,
        0x69,
        0x6e,
        0x67,
    ];

    // Serialize the probe with complete header blocks without interleaving frames.
    private readonly SemaphoreSlim writer = new(1, 1);
    private readonly byte[] outgoing = new byte[9];
    private int preface = 24,
        written,
        remaining;
    private bool continuation;
    private readonly byte[] incoming = new byte[17];
    private Memory<byte> buffered;
    private int payload;
    private bool endingHeaders;
    private bool firstFrame = true;

    private static int Size(byte[] header) =>
        (int)(BinaryPrimitives.ReadUInt32BigEndian(header) >> 8);

    private static int Id(byte[] header) =>
        BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(5)) & int.MaxValue;

    // SocketsHttpHandler also probes for flow control. Only the connection timer
    // initiates PINGs here. Peer PING acknowledgements always pass through.
    private bool LocalPing => outgoing[3] == Ping && (outgoing[4] & Ack) == 0;

    private async ValueTask Forward(ReadOnlyMemory<byte> bytes, CancellationToken token)
    {
        int start = 0,
            offset = Math.Min(preface, bytes.Length);
        preface -= offset;
        while (offset < bytes.Length)
        {
            if (written < 9)
            {
                var begin = offset;
                int n = Math.Min(9 - written, bytes.Length - offset);
                bytes.Slice(offset, n).CopyTo(outgoing.AsMemory(written));
                written += n;
                offset += n;
                if (written < 9)
                {
                    if (begin > start)
                        await inner.WriteAsync(bytes[start..begin], token).ConfigureAwait(false);
                    return;
                }
                remaining = Size(outgoing);
                if (outgoing[3] == Headers)
                    connection.SetStreamActive(Id(outgoing), true);
                if (LocalPing)
                {
                    if (begin > start)
                        await inner.WriteAsync(bytes[start..begin], token).ConfigureAwait(false);
                }
                else if (n != 9)
                {
                    await inner
                        .WriteAsync(outgoing.AsMemory(0, 9 - n), token)
                        .ConfigureAwait(false);
                }
            }
            int count = Math.Min(remaining, bytes.Length - offset);
            remaining -= count;
            offset += count;
            if (LocalPing)
                start = offset;
            if (remaining != 0)
                break;
            written = 0;
            switch (outgoing[3])
            {
                case Headers:
                case Continuation:
                    continuation = (outgoing[4] & EndHeaders) == 0;
                    break;
                case Reset:
                    connection.SetStreamActive(Id(outgoing), false);
                    break;
            }
        }
        if (start < bytes.Length)
            await inner.WriteAsync(bytes[start..], token).ConfigureAwait(false);
    }

    public override async ValueTask WriteAsync(
        ReadOnlyMemory<byte> buffer,
        CancellationToken cancellationToken = default
    )
    {
        await writer.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await Forward(buffer, cancellationToken).ConfigureAwait(false);
            await SendPing().ConfigureAwait(false);
        }
        catch (IOException)
        {
            connection.Dispose();
            throw;
        }
        finally
        {
            writer.Release();
        }
    }

    private ValueTask SendPing() =>
        written == 0 && !continuation && connection.TrySendPing()
            ? inner.WriteAsync(Probe.AsMemory())
            : ValueTask.CompletedTask;

    internal async Task PingAsync()
    {
        await writer.WaitAsync().ConfigureAwait(false);
        try
        {
            await SendPing().ConfigureAwait(false);
        }
        catch (Exception error)
            when (error is IOException or ObjectDisposedException or OperationCanceledException)
        {
            connection.Dispose();
        }
        finally
        {
            writer.Release();
        }
    }

    private async ValueTask<int> Receive(Memory<byte> buffer, CancellationToken token)
    {
        int n;
        try
        {
            n = await inner.ReadAsync(buffer, token).ConfigureAwait(false);
        }
        catch (IOException)
        {
            connection.Dispose();
            throw;
        }
        if (n > 0)
            connection.Received();
        else
            connection.Dispose();
        return n;
    }

    private async ValueTask<bool> Fill(Memory<byte> buffer, CancellationToken token)
    {
        while (!buffer.IsEmpty)
        {
            var n = await Receive(buffer, token).ConfigureAwait(false);
            if (n == 0)
                return false;
            buffer = buffer[n..];
        }
        return true;
    }

    private static bool ValidSettings(ReadOnlySpan<byte> settings)
    {
        while (!settings.IsEmpty)
        {
            var id = BinaryPrimitives.ReadUInt16BigEndian(settings);
            var value = BinaryPrimitives.ReadUInt32BigEndian(settings[2..]);
            if (
                (id is 2 or 8 && value > 1)
                || (id == 4 && value > int.MaxValue)
                || (id == 5 && value is < 16384 or > 16777215)
            )
                return false;
            settings = settings[6..];
        }
        return true;
    }

    private void CompleteFrame()
    {
        byte type = incoming[3],
            flags = incoming[4];
        if (type == Headers)
            endingHeaders = (flags & EndStream) != 0;
        if (
            type == Reset
            || (type == Data && (flags & EndStream) != 0)
            || (type is Headers or Continuation && endingHeaders && (flags & EndHeaders) != 0)
        )
            connection.SetStreamActive(Id(incoming), false);
    }

    public override async ValueTask<int> ReadAsync(
        Memory<byte> buffer,
        CancellationToken cancellationToken = default
    )
    {
        if (buffer.IsEmpty)
            return await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        while (buffered.IsEmpty)
        {
            if (payload > 0)
            {
                var n = await Receive(buffer[..Math.Min(payload, buffer.Length)], cancellationToken)
                    .ConfigureAwait(false);
                payload -= n;
                if (payload == 0)
                    CompleteFrame();
                return n;
            }
            if (!await Fill(incoming.AsMemory(0, 9), cancellationToken).ConfigureAwait(false))
                return 0;
            payload = Size(incoming);
            byte type = incoming[3],
                flags = incoming[4];
            if (firstFrame)
            {
                if (
                    type != Settings
                    || (flags & Ack) != 0
                    || Id(incoming) != 0
                    || payload > 16384
                    || payload % 6 != 0
                )
                    throw new IOException("Invalid HTTP/2 server preface.");
                var settings = new byte[9 + payload];
                incoming.AsSpan(0, 9).CopyTo(settings);
                if (!await Fill(settings.AsMemory(9), cancellationToken).ConfigureAwait(false))
                    return 0;
                if (!ValidSettings(settings.AsSpan(9)))
                    throw new IOException("Invalid HTTP/2 settings.");
                firstFrame = false;
                connection.Ready(this);
                payload = 0;
                buffered = settings;
                break;
            }
            if (type == Ping && flags == Ack && payload == 8 && Id(incoming) == 0)
            {
                if (!await Fill(incoming.AsMemory(9), cancellationToken).ConfigureAwait(false))
                    return 0;
                payload = 0;
                if (
                    incoming.AsSpan(9).SequenceEqual(Probe.AsSpan(9)) && connection.TryAcknowledge()
                )
                    continue;
                buffered = incoming;
                break;
            }
            if (type == GoAway && payload >= 8)
            {
                if (!await Fill(incoming.AsMemory(9, 8), cancellationToken).ConfigureAwait(false))
                    return 0;
                connection.Drain(
                    BinaryPrimitives.ReadInt32BigEndian(incoming.AsSpan(9)) & int.MaxValue
                );
                payload -= 8;
                buffered = incoming;
                break;
            }
            if (payload == 0)
                CompleteFrame();
            buffered = incoming.AsMemory(0, 9);
        }
        int copy = Math.Min(buffered.Length, buffer.Length);
        buffered[..copy].CopyTo(buffer);
        buffered = buffered[copy..];
        return copy;
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            connection.Dispose();
            inner.Dispose();
        }
        base.Dispose(disposing);
    }

    public override Task<int> ReadAsync(
        byte[] buffer,
        int offset,
        int count,
        CancellationToken token
    ) => ReadAsync(buffer.AsMemory(offset, count), token).AsTask();

    public override Task WriteAsync(
        byte[] buffer,
        int offset,
        int count,
        CancellationToken token
    ) => WriteAsync(buffer.AsMemory(offset, count), token).AsTask();

    public override int Read(byte[] buffer, int offset, int count) =>
        throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) =>
        throw new NotSupportedException();

    public override bool CanRead => inner.CanRead;
    public override bool CanWrite => inner.CanWrite;
    public override bool CanSeek => false;
    public override long Length => throw new NotSupportedException();
    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Flush() => inner.Flush();

    public override Task FlushAsync(CancellationToken cancellationToken) =>
        inner.FlushAsync(cancellationToken);
}
