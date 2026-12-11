using System.Diagnostics;
using Google.Protobuf;
using Zlink.Experiments.ServiceWire.V1;
using Wire = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec;

if (args.Length is not (1 or 3) || (args.Length == 3 && args[1] != "--measure"))
    throw new ArgumentException("usage: Harness fixtures.tsv [--measure iterations]");
var order = Environment.GetEnvironmentVariable("WIRE_COMPARE_ORDER");
if (order is not (null or "legacy-first" or "protobuf-first"))
    throw new ArgumentException("WIRE_COMPARE_ORDER must be legacy-first or protobuf-first");
var protobufFirst = order == "protobuf-first";
var decodeMode = Environment.GetEnvironmentVariable("WIRE_DECODE_MODE") ?? "parse_validate";
if (decodeMode is not ("parse" or "parse_validate"))
    throw new ArgumentException("WIRE_DECODE_MODE must be parse or parse_validate");
var measure = args.Length == 3;
var iterations = measure ? int.Parse(args[2]) : 100;
if (iterations < 100)
    throw new ArgumentOutOfRangeException(nameof(iterations));
var count = 0;

foreach (var row in File.ReadLines(args[0]))
{
    var fields = row.Split('\t');
    var command = fields[0];
    var label = command + " " + fields[1];
    var legacy = fields[2].Split(',').Select(Convert.FromHexString).ToArray();
    var protobufFrames = fields[3].Split(',').Select(Convert.FromHexString).ToArray();
    var context = new Wire.DecodeContext(null, null, null, 65536 - int.Parse(fields[4]), 65536);
    switch (command)
    {
        case "hello":
            Check<Wire.Hello1, Hello>(1, Hello.Parser, Wire.EncodeHello1, Wire.DecodeHello1);
            break;
        case "actorJoin":
            Check<Wire.ActorJoin28, ActorJoin>(28, ActorJoin.Parser, Wire.EncodeActorJoin28, Wire.DecodeActorJoin28);
            break;
        case "relocationPrepare":
            Check<Wire.RelocationPrepare40, RelocationPrepare>(40, RelocationPrepare.Parser, Wire.EncodeRelocationPrepare40, Wire.DecodeRelocationPrepare40);
            break;
        default:
            throw new InvalidDataException(command);
    }
    Console.WriteLine($"{label} {legacy.Sum(frame => frame.Length)} {protobufFrames.Sum(frame => frame.Length)}");
    count++;

    void Check<TLegacy, TProto>(byte id, MessageParser<TProto> parser,
        Func<TLegacy, Wire.DecodeContext, byte[][]> encodeLegacy,
        Func<IReadOnlyList<byte[]>, Wire.DecodeContext, TLegacy> decodeLegacy)
        where TProto : IMessage<TProto>
    {
        var header = new byte[] { 0x5a, 0x4d, 1, id, 0 };
        var legacyValue = decodeLegacy(legacy, context);
        var legacyEncoded = encodeLegacy(legacyValue, context);
        if (legacyEncoded.Length != legacy.Length ||
            !legacyEncoded.Zip(legacy).All(pair => pair.First.AsSpan().SequenceEqual(pair.Second)))
            throw new InvalidDataException($"{label} legacy round trip");

        if (protobufFrames.Length != legacy.Length ||
            !protobufFrames.Skip(1).Zip(legacy.Skip(1)).All(pair => pair.First.AsSpan().SequenceEqual(pair.Second)))
            throw new InvalidDataException($"{label} opaque payload frames");
        var protobufValue = DecodeProto(protobufFrames[0]);
        var protobufEncoded = EncodeProto(protobufValue);
        if (!protobufEncoded.AsSpan().SequenceEqual(protobufFrames[0]) || !protobufValue.Equals(DecodeProto(protobufEncoded)))
            throw new InvalidDataException($"{label} protobuf round trip");

        void LegacyOperations()
        {
            Loop(label + " legacy encode", () => encodeLegacy(legacyValue, context));
            Loop(label + " legacy decode", () => decodeLegacy(legacyEncoded, context));
        }
        void ProtobufOperations()
        {
            Loop(label + " protobuf encode", () => EncodeProto(protobufValue));
            var frame = protobufFrames[0];
            var replacement = command == "relocationPrepare"
                ? Environment.GetEnvironmentVariable("WIRE_RELOCATION_DECODE") : null;
            var prefix = fields[1] + ":";
            if (replacement?.StartsWith(prefix, StringComparison.Ordinal) == true)
            {
                frame = Convert.FromHexString(replacement.AsSpan(prefix.Length));
                DecodeProto(frame);
            }
            if (decodeMode == "parse")
                Loop(label + " protobuf decode", () => parser.ParseFrom(frame.AsSpan(header.Length)));
            else
                Loop(label + " protobuf decode", () => DecodeProto(frame));
        }
        if (protobufFirst) { ProtobufOperations(); LegacyOperations(); }
        else { LegacyOperations(); ProtobufOperations(); }

        byte[] EncodeProto(TProto value)
        {
            var frame = new byte[header.Length + value.CalculateSize()];
            header.CopyTo(frame, 0);
            value.WriteTo(frame.AsSpan(header.Length));
            return frame;
        }

        TProto DecodeProto(byte[] frame)
        {
            if (!frame.AsSpan().StartsWith(header))
                throw new InvalidDataException($"{label} protobuf header");
            return parser.ParseFrom(frame.AsSpan(header.Length));
        }
    }
}

if (count != 9)
    throw new InvalidDataException($"Expected 9 fixtures, found {count}");
Console.WriteLine($".NET OK ({count} cases, {iterations} iterations per operation)");

void Loop<T>(string label, Func<T> operation)
{
    T? sink = default;
    if (measure)
        for (var i = 0; i < 100; i++)
            sink = operation();
    var start = Stopwatch.GetTimestamp();
    for (var i = 0; i < iterations; i++)
        sink = operation();
    var elapsed = Stopwatch.GetElapsedTime(start);
    GC.KeepAlive(sink);
    if (measure)
        Console.WriteLine(FormattableString.Invariant($"{label} {elapsed.TotalMicroseconds / iterations:F3}"));
}
