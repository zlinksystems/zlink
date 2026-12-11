// SPDX-License-Identifier: Apache-2.0
#nullable enable
using System;
using System.IO;
using System.Text;

namespace Zlink.NetworkSync.Wire
{
    internal readonly struct SnapshotRecord
    {
        public SnapshotRecord(uint id, byte[] value) { Id = id; Value = value; }
        public uint Id { get; }
        public byte[] Value { get; }
        public int WireBytes => sizeof(uint) + sizeof(ushort) + Value.Length;
    }

    internal sealed class ObjectPacket
    {
        public string MatchId = "";
        public ulong Epoch;
        public ulong Tick;
        public ulong TickUs;
        public ulong SinceTickUs;
        public ulong? SnapshotUs;
        public ushort Index;
        public bool Reliable;
        public string ContentType = ObjectWire.Json;
        public ObjectFeedback? Feedback;
        public ArraySegment<SnapshotRecord> Records = Array.Empty<SnapshotRecord>();
        public ArraySegment<uint> Removed = Array.Empty<uint>();
    }

    internal sealed class ObjectFeedback
    {
        public ulong? LastActionId;
        public ulong? LastAppliedInputTick;
        public bool UsedFallbackInput;
        public InputTiming? Input;
    }

    internal sealed class InputTiming
    {
        public ulong TargetTick;
        public ulong T1Us;
        public ulong HoldUs;
        public long ArrivalMarginUs;
        public byte Disposition;
    }

    internal static class ObjectWire
    {
        public const string PacketName = "NetworkSyncObjectsV2";
        public const string Json = "application/json";
        public const string Protobuf = "application/x-protobuf";
        public const string MessagePack = "application/x-msgpack";
        // Typed JSON input omits the discriminator for JSON game values.
        public static string? InputContentType(string valueContentType) => valueContentType == Json ? null : valueContentType;

        private static readonly Encoding Utf8 = new UTF8Encoding(false, true);

        [Flags]
        private enum Fields : byte
        {
            SnapshotUs = 1,
            LastAction = 2,
            LastInput = 4,
            Fallback = 8,
            InputTiming = 16,
            Reliable = 32,
        }

        public static int HeaderBytes(string matchId, bool snapshotUs, ObjectFeedback? feedback) =>
            2 + Utf8.GetByteCount(matchId) + 4 * sizeof(ulong) + sizeof(ushort) + 2
            + sizeof(ushort) * 2 + (snapshotUs ? sizeof(ulong) : 0)
            + (feedback?.LastActionId.HasValue == true ? sizeof(ulong) : 0)
            + (feedback?.LastAppliedInputTick.HasValue == true ? sizeof(ulong) : 0)
            + (feedback?.Input != null ? 4 * sizeof(ulong) + 1 : 0);

        public static byte[] Encode(ObjectPacket packet)
        {
            var length = HeaderBytes(packet.MatchId, packet.SnapshotUs.HasValue, packet.Feedback)
                + packet.Removed.Count * sizeof(uint);
            foreach (var record in packet.Records)
                length += record.WireBytes;

            var buffer = new byte[length];
            using var stream = new MemoryStream(buffer);
            using var writer = new BinaryWriter(stream, Utf8);
            var matchId = Utf8.GetBytes(packet.MatchId);
            writer.Write(checked((ushort)matchId.Length));
            writer.Write(matchId);
            writer.Write(packet.Epoch);
            writer.Write(packet.Tick);
            writer.Write(packet.TickUs);
            writer.Write(packet.SinceTickUs);
            writer.Write(packet.Index);
            writer.Write(CodecId(packet.ContentType));
            var feedback = packet.Feedback;
            var fields = (packet.Reliable ? Fields.Reliable : 0)
                | (packet.SnapshotUs.HasValue ? Fields.SnapshotUs : 0)
                | (feedback?.LastActionId.HasValue == true ? Fields.LastAction : 0)
                | (feedback?.LastAppliedInputTick.HasValue == true ? Fields.LastInput : 0)
                | (feedback?.UsedFallbackInput == true ? Fields.Fallback : 0)
                | (feedback?.Input != null ? Fields.InputTiming : 0);
            writer.Write((byte)fields);
            if (packet.SnapshotUs is ulong snapshotUs)
                writer.Write(snapshotUs);
            if (feedback?.LastActionId is ulong action)
                writer.Write(action);
            if (feedback?.LastAppliedInputTick is ulong input)
                writer.Write(input);
            if (feedback?.Input is InputTiming timing)
            {
                writer.Write(timing.TargetTick);
                writer.Write(timing.T1Us);
                writer.Write(timing.HoldUs);
                writer.Write(timing.ArrivalMarginUs);
                writer.Write(timing.Disposition);
            }

            writer.Write(checked((ushort)packet.Records.Count));
            foreach (var record in packet.Records)
            {
                writer.Write(record.Id);
                writer.Write(checked((ushort)record.Value.Length));
                writer.Write(record.Value);
            }

            writer.Write(checked((ushort)packet.Removed.Count));
            foreach (var id in packet.Removed)
                writer.Write(id);
            return buffer;
        }

        public static ObjectPacket Decode(ReadOnlyMemory<byte> bytes)
        {
            using var stream = new MemoryStream(bytes.ToArray(), writable: false);
            using var reader = new BinaryReader(stream, Utf8);
            var packet = new ObjectPacket
            {
                MatchId = Utf8.GetString(ReadBytes(reader, reader.ReadUInt16())),
                Epoch = reader.ReadUInt64(),
                Tick = reader.ReadUInt64(),
                TickUs = reader.ReadUInt64(),
                SinceTickUs = reader.ReadUInt64(),
                Index = reader.ReadUInt16(),
                ContentType = ContentType(reader.ReadByte()),
            };
            var fields = (Fields)reader.ReadByte();
            packet.Reliable = (fields & Fields.Reliable) != 0;
            if (((byte)fields & ~63) != 0 || (packet.Index != 0 && (fields & ~(Fields.SnapshotUs | Fields.Reliable)) != 0)
                || packet.TickUs == 0)
                throw new InvalidDataException("Invalid object snapshot header.");
            if ((fields & Fields.SnapshotUs) != 0)
            {
                packet.SnapshotUs = reader.ReadUInt64();
                if (packet.SnapshotUs == 0)
                    throw new InvalidDataException("The snapshot interval must be positive.");
            }
            if (packet.Index == 0)
            {
                packet.Feedback = new ObjectFeedback
                {
                    LastActionId = (fields & Fields.LastAction) != 0 ? reader.ReadUInt64() : (ulong?)null,
                    LastAppliedInputTick = (fields & Fields.LastInput) != 0 ? reader.ReadUInt64() : (ulong?)null,
                    UsedFallbackInput = (fields & Fields.Fallback) != 0,
                };
                if ((fields & Fields.InputTiming) != 0)
                {
                    var timing = new InputTiming
                    {
                        TargetTick = reader.ReadUInt64(),
                        T1Us = reader.ReadUInt64(),
                        HoldUs = reader.ReadUInt64(),
                        ArrivalMarginUs = reader.ReadInt64(),
                        Disposition = reader.ReadByte(),
                    };
                    if (timing.Disposition > 3)
                        throw new InvalidDataException("Unknown input feedback disposition.");
                    packet.Feedback.Input = timing;
                }
            }

            var count = reader.ReadUInt16();
            if (count * 6 > stream.Length - stream.Position)
                throw new InvalidDataException("Truncated object records.");
            var records = new SnapshotRecord[count];
            for (var i = 0; i < records.Length; i++)
                records[i] = new SnapshotRecord(reader.ReadUInt32(), ReadBytes(reader, reader.ReadUInt16()));
            packet.Records = records;

            count = reader.ReadUInt16();
            if (count * sizeof(uint) != stream.Length - stream.Position)
                throw new InvalidDataException("Invalid removed object list length.");
            var removed = new uint[count];
            for (var i = 0; i < removed.Length; i++)
                removed[i] = reader.ReadUInt32();
            packet.Removed = removed;
            return packet;
        }

        private static byte[] ReadBytes(BinaryReader reader, int length)
        {
            var value = reader.ReadBytes(length);
            if (value.Length != length)
                throw new EndOfStreamException();
            return value;
        }

        private static byte CodecId(string contentType) => contentType switch
        {
            Json => 0, Protobuf => 1, MessagePack => 2,
            _ => throw new InvalidDataException("Unknown object payload codec."),
        };

        private static string ContentType(byte codec) => codec switch
        {
            0 => Json, 1 => Protobuf, 2 => MessagePack,
            _ => throw new InvalidDataException("Unknown object payload codec."),
        };
    }
}
