using System.Text.Json;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Codecs.MessagePack;
using Zlink.Framework.Codecs.Protobuf;

namespace Zlink.NetworkSync.Server;

internal sealed class NetworkSyncPayloadCodec(IZlinkStreamPayloadCodec codec)
{
    private readonly IZlinkStreamCodecRegistration _registration = (IZlinkStreamCodecRegistration)codec;

    public string ContentType => _registration.ContentType;

    public byte[] Encode<T>(T value) => codec.Encode(value).Payload.ToArray();

    public T Decode<T>(byte[] bytes) =>
        codec.Decode<T>(new ZlinkStreamEncodedPayload(
            _registration.Codec, bytes ?? throw new JsonException("A binary game payload must be base64.")));

    public static NetworkSyncPayloadCodec? Resolve(string? contentType)
    {
        if (string.Equals(contentType, NetworkSyncOptions.JsonCodec, StringComparison.OrdinalIgnoreCase))
            return null;

        foreach (var codec in BuiltInCodecs)
        {
            if (string.Equals(contentType, codec.ContentType, StringComparison.OrdinalIgnoreCase))
                return codec;
        }

        throw new ArgumentException($"Codec '{contentType}' is not a Network Sync codec content type.",
            nameof(NetworkSyncOptions.Codec));
    }

    private static readonly NetworkSyncPayloadCodec[] BuiltInCodecs =
        [new(ZLinkProtobufCodec.Default), new(ZLinkMessagePackCodec.Default)];
}
