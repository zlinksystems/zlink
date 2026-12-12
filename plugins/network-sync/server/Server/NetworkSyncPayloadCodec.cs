using System.Text.Json;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Codecs.MessagePack;
using Zlink.Framework.Codecs.Protobuf;
using Zlink.NetworkSync.Wire;

namespace Zlink.NetworkSync.Server;

internal abstract class NetworkSyncPayloadCodec
{
    public abstract string WireContentType { get; }

    public abstract byte[] Encode<T>(T value);

    public virtual void ValidateGameType(Type type) { }

    public static NetworkSyncPayloadCodec Resolve(string? contentType)
    {
        if (string.Equals(contentType, ObjectWire.Json, StringComparison.OrdinalIgnoreCase))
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
        public override string WireContentType => ObjectWire.Json;
        public override byte[] Encode<T>(T value) => JsonSerializer.SerializeToUtf8Bytes(value, WireJson.Options);
    }

    internal sealed class Binary(IZlinkStreamPayloadCodec codec) : NetworkSyncPayloadCodec
    {
        private readonly NetworkSyncBinaryCodec _codec = new(codec, (IZlinkStreamCodecRegistration)codec);

        public override string WireContentType => _codec.ContentType;

        public override void ValidateGameType(Type type) => _codec.ValidateGameType(type, nameof(NetworkSyncOptions.Codec));

        public T Decode<T>(JsonElement value) => _codec.Decode<T>(value);

        public override byte[] Encode<T>(T value) => _codec.Encode(value);
    }
}
