// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.Text.Json;
using Systems.Zlink.Stream.Connector.Contracts;

namespace Zlink.NetworkSync
{
    public sealed partial class NetworkSyncClient<TInput, TAction, TState>
    {
        private delegate Func<TState, TState> PrepareDelta(PayloadCodec codec, JsonElement element);

        private abstract class PayloadCodec
        {
            public static readonly PayloadCodec Json = new JsonPayloadCodec();

            public abstract string? WireContentType { get; }

            public abstract T Decode<T>(JsonElement element);

            public abstract Func<TState, TState>? ReadDelta(JsonElement delta, PrepareDelta? prepare);

            public abstract INetworkSyncInputPacket PrepareInput(TInput input,
                NetworkSyncAction<TAction>[] actions, out long? encodedSize);

            public static PayloadCodec Resolve(IZlinkStreamPayloadCodec? codec)
            {
                if (codec is null)
                    return Json;
                if (codec is IZlinkStreamCodecRegistration registration &&
                    NetworkSyncBinaryCodec.CodecForContentType(registration.ContentType) == registration.Codec)
                    return new BinaryPayloadCodec(new NetworkSyncBinaryCodec(codec, registration));
                throw new ArgumentException("Use JSON or a registered Protobuf or MessagePack payload codec.", "connector");
            }
        }

        private sealed class JsonPayloadCodec : PayloadCodec
        {
            public override string? WireContentType => null;

            public override T Decode<T>(JsonElement element) =>
                element.Deserialize<T>(ZlinkStreamJsonCodec.SerializerOptions)!;

            public override Func<TState, TState>? ReadDelta(JsonElement delta, PrepareDelta? prepare) =>
                prepare is null ? null : baseline => prepare(this, delta)(baseline);

            public override INetworkSyncInputPacket PrepareInput(TInput input,
                NetworkSyncAction<TAction>[] actions, out long? encodedSize)
            {
                encodedSize = null;
                return new NetworkSyncInputV1<TInput, TAction> { Input = input, Actions = actions };
            }
        }

        private sealed class BinaryPayloadCodec : PayloadCodec
        {
            private readonly NetworkSyncBinaryCodec _codec;

            public BinaryPayloadCodec(NetworkSyncBinaryCodec codec) => _codec = codec;

            public override string WireContentType => _codec.ContentType;

            public override T Decode<T>(JsonElement element) => _codec.Decode<T>(element);

            public override Func<TState, TState>? ReadDelta(JsonElement delta, PrepareDelta? prepare)
            {
                if (prepare is not null)
                    return prepare(this, delta);
                // Validate the wire value even when the game has no delta decoder.
                NetworkSyncBinaryCodec.ReadBytes(delta);
                return null;
            }

            public override INetworkSyncInputPacket PrepareInput(TInput input,
                NetworkSyncAction<TAction>[] actions, out long? encodedSize)
            {
                var binaryInput = _codec.Encode(input);
                long size = binaryInput.Length;
                var binaryActions = new NetworkSyncAction<byte[]>[actions.Length];
                for (var i = 0; i < actions.Length; i++)
                {
                    var action = actions[i];
                    var bytes = _codec.Encode(action.Payload!);
                    size += bytes.Length;
                    binaryActions[i] = new NetworkSyncAction<byte[]>
                    {
                        ActionId = action.ActionId,
                        Payload = bytes,
                        View = action.View,
                    };
                }

                encodedSize = size;
                return new NetworkSyncInputV1<byte[], byte[]>
                {
                    Input = binaryInput,
                    Actions = binaryActions,
                    PayloadCodec = WireContentType,
                };
            }
        }
    }
}
