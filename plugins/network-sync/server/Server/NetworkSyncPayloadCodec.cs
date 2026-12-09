using System.Buffers.Text;
using System.Text.Json;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Codecs.MessagePack;
using Zlink.Framework.Codecs.Protobuf;
using Zlink.Framework.Contracts.Streams;

namespace Zlink.NetworkSync.Server;

internal abstract class NetworkSyncPayloadCodec
{
    public abstract string? WireContentType { get; }

    public abstract ISnapshotPayload Prepare<T>(T value);

    public virtual void ValidateGameType(Type type) { }

    public static NetworkSyncPayloadCodec Resolve(string? contentType)
    {
        if (string.Equals(contentType, NetworkSyncOptions.JsonCodec, StringComparison.OrdinalIgnoreCase))
            return Json;

        foreach (var codec in BuiltInCodecs)
        {
            if (string.Equals(contentType, codec.WireContentType, StringComparison.OrdinalIgnoreCase))
                return codec;
        }

        throw new ArgumentException($"Codec '{contentType}' is not a Network Sync codec content type.",
            nameof(NetworkSyncOptions.Codec));
    }

    private static readonly NetworkSyncPayloadCodec Json = new JsonPayloadCodec();

    private static readonly NetworkSyncPayloadCodec[] BuiltInCodecs =
        [new Binary(ZLinkProtobufCodec.Default), new Binary(ZLinkMessagePackCodec.Default)];

    private sealed class JsonPayloadCodec : NetworkSyncPayloadCodec
    {
        public override string? WireContentType => null;
        public override ISnapshotPayload Prepare<T>(T value) => new SnapshotPayload<T>(value, null);
    }

    internal sealed class Binary(IZlinkStreamPayloadCodec codec) : NetworkSyncPayloadCodec
    {
        private readonly NetworkSyncBinaryCodec _codec = new(codec, (IZlinkStreamCodecRegistration)codec);

        public override string WireContentType => _codec.ContentType;

        public override void ValidateGameType(Type type) => _codec.ValidateGameType(type, nameof(NetworkSyncOptions.Codec));

        public T Decode<T>(JsonElement value) => _codec.Decode<T>(value);

        public override ISnapshotPayload Prepare<T>(T value)
        {
            var bytes = _codec.Encode(value);
            return new SnapshotPayload<byte[]>(bytes, WireContentType, Base64.GetMaxEncodedToUtf8Length(bytes.Length));
        }
    }

    private sealed class SnapshotPayload<T>(T value, string? contentType, int? size = null) : ISnapshotPayload
    {
        private int? _size = size;
        public int Size => _size ??= JsonSerializer.SerializeToUtf8Bytes(value, WireJson.Options).Length;

        public IZLinkBoundSessionSendCall SendFull(IZLinkBoundSession session, AnchorV1 anchor, ulong? lastActionId,
            ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback) =>
            session.Send(new NetworkSyncSnapshotV1<T>(anchor, value, lastActionId, lastAppliedInputTick,
                usedFallbackInput, feedback, contentType));

        public IZLinkBoundSessionSendCall SendDelta(IZLinkBoundSession session, AnchorV1 anchor, ulong baseTick,
            ulong? lastActionId, ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback) =>
            session.Send(new NetworkSyncDeltaSnapshotV1<T>(anchor, baseTick, value, lastActionId, lastAppliedInputTick,
                usedFallbackInput, feedback, contentType));
    }
}

internal interface ISnapshotPayload
{
    int Size { get; }

    IZLinkBoundSessionSendCall SendFull(IZLinkBoundSession session, AnchorV1 anchor, ulong? lastActionId,
        ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback);

    IZLinkBoundSessionSendCall SendDelta(IZLinkBoundSession session, AnchorV1 anchor, ulong baseTick,
        ulong? lastActionId, ulong? lastAppliedInputTick, bool usedFallbackInput, FeedbackV1? feedback);
}

internal sealed class SnapshotState<T>(T value, NetworkSyncPayloadCodec codec)
{
    private ISnapshotPayload? _payload;

    public T Value { get; } = value;
    public ISnapshotPayload Payload => _payload ??= codec.Prepare(Value);
}
