using System.Text.Json;
using System.Text.Json.Serialization;
using Systems.Zlink.Stream.Connector.Internal;

namespace WithGrpcBench.Shared;

// Declaration order is the shared fixture's Framework JSON v1 wire order.
// Required init properties use the Framework's declared-nullability setter checks.
public interface IBenchGameMessage
{
    long Phase { get; }
    long Run { get; }
    long Seq { get; }
}

public sealed record BenchGameMessage : IBenchGameMessage
{
    public required string DisplayName { get; init; }
    public required long Gold { get; init; }
    public required int Heading { get; init; }
    public required long Hp { get; init; }
    public required IReadOnlyList<BenchGameItem> Items { get; init; }
    public required long Level { get; init; }
    public required long Mp { get; init; }
    public required bool Online { get; init; }
    public required long Phase { get; init; }
    public required string PlayerId { get; init; }
    public required string RoomId { get; init; }
    public required long Run { get; init; }
    public required long SentNs { get; init; }
    public required long Seq { get; init; }
    public required string Session { get; init; }
    public required int X { get; init; }
    public required int Y { get; init; }
    public required int Z { get; init; }
}

public sealed record BenchGameItem
{
    public required int Count { get; init; }
    public required string Id { get; init; }
    public required int Slot { get; init; }
}

public sealed record BenchSmallMessage : IBenchGameMessage
{
    [JsonPropertyName("d")]
    public required string DisplayName { get; init; }
    [JsonPropertyName("p")]
    public required int Phase { get; init; }
    [JsonPropertyName("r")]
    public required long Run { get; init; }
    [JsonPropertyName("s")]
    public required long Seq { get; init; }

    long IBenchGameMessage.Phase => Phase;
}

public static class BenchGamePayloads
{
    private const long RunBase = 1_000_000_000L;
    private const long RunLimit = 9_000_000_000L;
    private const long SeqBase = 1_000_000_000_000_000L;
    private const long StreamStride = 1_000_000_000_000L;
    private const int StreamLimit = 900;
    private const long TimestampOffsetNs = 1_000_000_000_000_000_000L;
    private const ulong SmallTimestampMask = (1UL << 60) - 1;
    private const string Base64Url = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

    public static long TimestampNow()
    {
        var now = BenchMetricHeaders.NowNs();
        ArgumentOutOfRangeException.ThrowIfNegative(now);
        return checked(TimestampOffsetNs + now);
    }

    private static long EncodeRun(long runId)
    {
        if (runId < 0 || runId >= RunLimit)
            throw new ArgumentOutOfRangeException(nameof(runId));
        return RunBase + runId;
    }

    private static long EncodeSequence(int stream, ulong sequence)
    {
        if (stream < 0 || stream >= StreamLimit)
            throw new ArgumentOutOfRangeException(nameof(stream));
        if (sequence >= StreamStride)
            throw new ArgumentOutOfRangeException(nameof(sequence));
        return SeqBase + stream * StreamStride + (long)sequence;
    }

    private static int EncodePhase(BenchPhase phase) => phase switch
    {
        BenchPhase.Warmup or BenchPhase.Active => (int)phase,
        _ => throw new ArgumentOutOfRangeException(nameof(phase)),
    };

    public static bool HasValidStamp(IBenchGameMessage value) =>
        value.Run >= RunBase && value.Run < RunBase + RunLimit
        && value.Seq >= SeqBase && value.Seq < SeqBase + StreamLimit * StreamStride
        && value.Phase is 0 or 1
        && (value is not BenchSmallMessage small || TryDecodeSmallTimestamp(small.DisplayName, out _))
        && (value is not BenchGameMessage mixed || mixed.SentNs >= TimestampOffsetNs);

    public static string EncodeSmallTimestamp(long timestampNs)
    {
        var value = unchecked((ulong)timestampNs) & SmallTimestampMask;
        Span<char> encoded = stackalloc char[10];
        for (var index = encoded.Length - 1; index >= 0; index--)
        {
            encoded[index] = Base64Url[(int)(value & 63)];
            value >>= 6;
        }
        return new string(encoded);
    }

    public static bool TryDecodeSmallTimestamp(string displayName, out long timestampNs)
    {
        timestampNs = 0;
        if (displayName.Length != 10)
            return false;
        ulong value = 0;
        foreach (var character in displayName)
        {
            var digit = Base64Url.IndexOf(character);
            if (digit < 0)
                return false;
            value = (value << 6) | (uint)digit;
        }
        timestampNs = (long)value;
        return true;
    }

    public static long SmallTimestampNow() => BenchMetricHeaders.NowNs() & (long)SmallTimestampMask;

    public static long SmallElapsedNs(long sentNs) =>
        (SmallTimestampNow() - sentNs) & (long)SmallTimestampMask;

    public static int ItemCount(int payloadSize) =>
        payloadSize switch
        {
            1024 => 16,
            4096 => 88,
            65536 => 1527,
            _ => throw new ArgumentOutOfRangeException(
                nameof(payloadSize),
                payloadSize,
                $"zlink-dotnet-json and zlink-framework-dotnet-json support payload sizes 1024, 4096, and 65536 only. Received {payloadSize}."
            ),
        };

    public static BenchGameMessage Create(
        long runId,
        BenchPhase phase,
        ulong sequence,
        int payloadSize,
        int stream = 0
    ) => Create(runId, phase, sequence, TimestampNow(), payloadSize, stream);

    public static BenchGameMessage Create(
        long runId,
        BenchPhase phase,
        ulong sequence,
        long sentNs,
        int payloadSize,
        int stream = 0
    )
    {
        var run = EncodeRun(runId);
        var seq = EncodeSequence(stream, sequence);
        var wirePhase = EncodePhase(phase);
        ArgumentOutOfRangeException.ThrowIfLessThan(sentNs, TimestampOffsetNs);
        var itemCount = ItemCount(payloadSize);
        return new()
        {
            DisplayName = payloadSize switch
            {
                1024 => "Player_1",
                4096 => "Play",
                _ => "Player_1234567890",
            },
            Gold = 987654321,
            Heading = 271,
            Hp = 287,
            Items = Enumerable
                .Range(0, itemCount)
                .Select(index => new BenchGameItem
                {
                    Count = index % 9 + 1,
                    Id = $"item-{index + 1:D8}",
                    Slot = index % 32,
                })
                .ToArray(),
            Level = 42,
            Mp = 164,
            Online = true,
            Phase = wirePhase,
            PlayerId = "player-0000000000000001",
            RoomId = "room-000000000000000001",
            Run = run,
            SentNs = sentNs,
            Seq = seq,
            Session = "session-0000000000000001",
            X = -123456,
            Y = 7890,
            Z = 654321,
        };
    }

    public static BenchSmallMessage CreateSmall(
        long runId, BenchPhase phase, ulong sequence, int stream = 0, long? monotonicNs = null
    ) =>
        new()
        {
            DisplayName = EncodeSmallTimestamp(monotonicNs ?? SmallTimestampNow()),
            Phase = EncodePhase(phase),
            Run = EncodeRun(runId),
            Seq = EncodeSequence(stream, sequence),
        };

    public static byte[] EncodeStandard(BenchGameMessage value) =>
        JsonSerializer.SerializeToUtf8Bytes(value, ZLinkJsonSerializerOptions.FrameworkPayload);

    public static byte[] EncodeSmallStandard(BenchSmallMessage value) =>
        JsonSerializer.SerializeToUtf8Bytes(value, ZLinkJsonSerializerOptions.FrameworkPayload);

    public static BenchGameMessage DecodeStandard(ReadOnlySpan<byte> value)
    {
        ZLinkFrameworkJsonDocument.ValidateDocument(value);
        return JsonSerializer.Deserialize<BenchGameMessage>(
                value,
                ZLinkJsonSerializerOptions.FrameworkPayload
            ) ?? throw new JsonException("Game JSON body decoded to null.");
    }

    public static bool HasExpectedStamp(
        IBenchGameMessage value,
        long runId,
        BenchPhase phase,
        ulong sequence,
        int stream = 0
    ) =>
        HasValidStamp(value)
        && value.Run == EncodeRun(runId)
        && value.Phase == EncodePhase(phase)
        && value.Seq == EncodeSequence(stream, sequence);
}
