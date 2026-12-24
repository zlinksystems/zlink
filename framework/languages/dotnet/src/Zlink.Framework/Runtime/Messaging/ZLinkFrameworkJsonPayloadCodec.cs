using System.Buffers;
using System.Text.Json;

namespace Zlink.Framework.Runtime.Messaging;

internal static class ZLinkFrameworkJsonPayloadCodec
{
    internal static IZLinkMessageSerializer ReceiveSerializer { get; } =
        new JsonMessageSerializer();

    internal static T? Deserialize<T>(ReadOnlySpan<byte> payload) =>
        (T?)Deserialize(payload, typeof(T));

    internal static object? Deserialize(ReadOnlySpan<byte> payload, Type type)
    {
        var typeInfo = ZLinkJsonSerializerOptions.FrameworkPayload.GetTypeInfo(type);
        if (ZLinkFrameworkJsonDocument.TryReadScalarObject(payload, typeInfo, out var value))
            return value;

        try
        {
            ZLinkFrameworkJsonDocument.ValidateDocument(payload, typeInfo);
            return JsonSerializer.Deserialize(payload, typeInfo);
        }
        catch (JsonException error) when (IsProfileFailure(error))
        {
            throw DescribeDecodeFailure(type, error, payload);
        }
    }

    internal static byte[] Serialize<T>(T value)
    {
        try
        {
            return JsonSerializer.SerializeToUtf8Bytes(
                value,
                ZLinkJsonSerializerOptions.FrameworkPayload
            );
        }
        catch (JsonException error) when (IsProfileFailure(error))
        {
            throw DescribeFailure(typeof(T), error);
        }
    }

    internal static byte[] Serialize(object? value, Type type)
    {
        try
        {
            return JsonSerializer.SerializeToUtf8Bytes(
                value,
                type,
                ZLinkJsonSerializerOptions.FrameworkPayload
            );
        }
        catch (JsonException error) when (IsProfileFailure(error))
        {
            throw DescribeFailure(type, error);
        }
    }

    internal static Message SerializePart(object? value, Type type)
    {
        using var buffer = SerializePooled(value, type);
        return Message.From(buffer.WrittenSpan);
    }

    internal static PooledJsonBufferWriter SerializePooled(object? value, Type type)
    {
        var options = ZLinkJsonSerializerOptions.FrameworkPayload;
        var buffer = PooledJsonBufferWriter.TakeScratch();
        try
        {
            var writer = buffer.AcquireWriter();
            JsonSerializer.Serialize(writer, value, type, options);
            writer.Flush();
            return buffer;
        }
        catch (Exception error)
        {
            buffer.DiscardWriter();
            buffer.Dispose();
            if (error is JsonException profile && IsProfileFailure(profile))
                throw DescribeFailure(type, profile);
            throw;
        }
    }

    private static bool IsProfileFailure(JsonException error) =>
        error.Data.Contains(ZLinkJsonSerializerOptions.DiagnosticTokenOffset);

    private static JsonException DescribeDecodeFailure(
        Type type,
        JsonException error,
        ReadOnlySpan<byte> payload
    ) =>
        DescribeFailure(
            type,
            error,
            error.Data[ZLinkJsonSerializerOptions.DiagnosticTokenOffset] is long tokenOffset
            && tokenOffset >= 0
                ? ZLinkFrameworkJsonDocument.PropertyPathAt(payload, tokenOffset)
                : null
        );

    private static JsonException DescribeFailure(
        Type type,
        JsonException error,
        string? path = null
    ) =>
        new(
            $"Message '{type.Name}' ({path ?? error.Path ?? "$"}): {error.Message}",
            path ?? error.Path,
            error.LineNumber,
            error.BytePositionInLine,
            error.InnerException
        );

    internal sealed class PooledJsonBufferWriter : IBufferWriter<byte>, IDisposable
    {
        private const int DefaultScratchCapacity = 256;
        private const int MaxRetainedScratchCapacity = 64 * 1024;

        private static readonly JsonWriterOptions WriterOptions = CreateWriterOptions();

        [ThreadStatic]
        private static PooledJsonBufferWriter? _scratch;

        private Utf8JsonWriter? _jsonWriter;

        private byte[] _buffer = ArrayPool<byte>.Shared.Rent(DefaultScratchCapacity);
        private int _written;
        private bool _active;

        internal ReadOnlySpan<byte> WrittenSpan => _buffer.AsSpan(0, _written);

        internal Utf8JsonWriter AcquireWriter()
        {
            if (_jsonWriter is null)
                _jsonWriter = new Utf8JsonWriter(this, WriterOptions);
            else
                _jsonWriter.Reset(this);
            return _jsonWriter;
        }

        // A converter may have disposed the writer before it failed, and a disposed writer cannot
        // be reset, so a failed serialization never hands its writer to the next one. The writer
        // may also have filled the buffer past its last flush, so all of it counts as written and
        // is cleared if the buffer goes back to the shared pool.
        internal void DiscardWriter()
        {
            _jsonWriter = null;
            _written = _buffer.Length;
        }

        internal static PooledJsonBufferWriter TakeScratch()
        {
            var writer = _scratch;
            if (writer is not null)
                _scratch = null;
            else
                writer = new PooledJsonBufferWriter();
            writer._active = true;
            writer._written = 0;
            return writer;
        }

        public void Advance(int count)
        {
            if ((uint)count > (uint)(_buffer.Length - _written))
                throw new ArgumentOutOfRangeException(nameof(count));
            _written += count;
        }

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            EnsureCapacity(sizeHint);
            return _buffer.AsMemory(_written);
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            EnsureCapacity(sizeHint);
            return _buffer.AsSpan(_written);
        }

        public void Dispose()
        {
            if (!_active)
                return;
            _active = false;
            if (_buffer.Length <= MaxRetainedScratchCapacity && _scratch is null)
            {
                _written = 0;
                _scratch = this;
                return;
            }
            _jsonWriter = null;
            ReturnBuffer();
            _buffer = [];
            _written = 0;
        }

        private static JsonWriterOptions CreateWriterOptions()
        {
            var options = ZLinkJsonSerializerOptions.FrameworkPayload;
            return new JsonWriterOptions
            {
                Encoder = options.Encoder,
                Indented = options.WriteIndented,
                MaxDepth = options.MaxDepth == 0 ? 64 : options.MaxDepth,
                SkipValidation = true,
            };
        }

        private void EnsureCapacity(int sizeHint)
        {
            if (sizeHint < 0)
                throw new ArgumentOutOfRangeException(nameof(sizeHint));
            var required = checked(_written + Math.Max(sizeHint, 1));
            if (required <= _buffer.Length)
                return;

            var expanded = ArrayPool<byte>.Shared.Rent(required);
            WrittenSpan.CopyTo(expanded);
            ReturnBuffer();
            _buffer = expanded;
        }

        private void ReturnBuffer()
        {
            _buffer.AsSpan(0, _written).Clear();
            ArrayPool<byte>.Shared.Return(_buffer);
        }
    }

    private sealed class JsonMessageSerializer
        : IZLinkMessageSerializer,
            IZLinkMessageSpanDeserializer
    {
        ZLinkEncodedPayload IZLinkMessageSerializer.Serialize(object value, Type type) =>
            ZLinkEncodedPayload.FromOwned(Serialize(value, type));

        object? IZLinkMessageSerializer.Deserialize(ZLinkEncodedPayload payload, Type type) =>
            Deserialize(payload.Bytes.Span, type);

        object? IZLinkMessageSpanDeserializer.Deserialize(ReadOnlySpan<byte> payload, Type type) =>
            Deserialize(payload, type);
    }
}
