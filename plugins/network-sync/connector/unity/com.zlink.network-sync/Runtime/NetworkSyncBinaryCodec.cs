// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.Text.Json;
using Systems.Zlink.Stream.Connector.Contracts;

namespace Zlink.NetworkSync
{
    internal sealed class NetworkSyncBinaryCodec
    {
        private readonly IZlinkStreamPayloadCodec _codec;
        private readonly IZlinkStreamCodecRegistration _registration;

        public NetworkSyncBinaryCodec(IZlinkStreamPayloadCodec codec, IZlinkStreamCodecRegistration registration)
        {
            _codec = codec;
            _registration = registration;
        }

        public string ContentType => _registration.ContentType;

        public byte[] Encode<T>(T value) => _codec.Encode(value).Payload.ToArray();

        public T Decode<T>(JsonElement element) => Decode<T>(ReadBytes(element));

        public T Decode<T>(ReadOnlyMemory<byte> bytes) =>
            _codec.Decode<T>(new ZlinkStreamEncodedPayload(_registration.Codec, bytes));

        public void ValidateGameType(Type type, string parameterName)
        {
            if (_registration.Codec != ZlinkStreamCodec.Protobuf)
                return;

            // The Unity package can run without a reference to Google.Protobuf.
            var message = Array.Exists(type.GetInterfaces(), contract =>
                contract.FullName == "Google.Protobuf.IMessage" &&
                contract.Assembly.GetName().Name == "Google.Protobuf");
            if (!message)
                throw new ArgumentException($"Protobuf game payload type '{type}' must implement Google.Protobuf.IMessage.",
                    parameterName);
        }

        public static byte[] ReadBytes(JsonElement element)
        {
            if (element.ValueKind != JsonValueKind.String || !element.TryGetBytesFromBase64(out var bytes))
                throw new JsonException("A binary game payload must be a padded base64 string.");
            return bytes;
        }

        // Network Sync wire v1 assigns these content types to the two supported STREAM codec IDs.
        public static ZlinkStreamCodec? CodecForContentType(string? contentType) => contentType switch
        {
            "application/x-protobuf" => ZlinkStreamCodec.Protobuf,
            "application/x-msgpack" => ZlinkStreamCodec.MessagePack,
            _ => null,
        };
    }
}
