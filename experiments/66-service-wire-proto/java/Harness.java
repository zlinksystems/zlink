package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

import zlink.experiment.service.v1.ServiceCommands;

public final class Harness {
    private static volatile Object result;

    @FunctionalInterface
    private interface Operation<T> {
        T run() throws IOException;
    }

    public static void main(String[] args) throws IOException {
        if (args.length != 1 && (args.length != 3 || !args[1].equals("--measure"))) {
            throw new IllegalArgumentException("usage: Harness fixtures.tsv [--measure iterations]");
        }
        String order = System.getenv("WIRE_COMPARE_ORDER");
        if (order != null && !order.equals("legacy-first") && !order.equals("protobuf-first")) {
            throw new IllegalArgumentException("WIRE_COMPARE_ORDER must be legacy-first or protobuf-first");
        }
        boolean protobufFirst = "protobuf-first".equals(order);
        boolean measure = args.length == 3;
        int iterations = measure ? Integer.parseInt(args[2]) : 100;
        if (iterations < 100) {
            throw new IllegalArgumentException("at least 100 iterations required");
        }
        HexFormat hex = HexFormat.of();
        int count = 0;
        for (String row : Files.readAllLines(Path.of(args[0]))) {
            String[] fields = row.split("\t");
            String label = fields[0] + " " + fields[1];
            List<byte[]> legacy = Arrays.stream(fields[2].split(",")).map(hex::parseHex).toList();
            byte[] protobuf = hex.parseHex(fields[3]);
            var context = new ServiceWireCodec.DecoderContext(null, null, null, 65536L, 65536L - Long.parseLong(fields[4]));
            switch (fields[0]) {
                case "hello" -> check(label, 1, legacy, protobuf, ServiceCommands.Hello.parser(), context, measure, iterations, protobufFirst);
                case "actorJoin" -> check(label, 28, legacy, protobuf, ServiceCommands.ActorJoin.parser(), context, measure, iterations, protobufFirst);
                case "relocationPrepare" ->
                    check(label, 40, legacy, protobuf, ServiceCommands.RelocationPrepare.parser(), context, measure, iterations, protobufFirst);
                default -> throw new IOException("Unknown command " + fields[0]);
            }
            System.out.printf("%s %d %d%n", label, legacy.stream().mapToInt(frame -> frame.length).sum(), protobuf.length);
            count++;
        }
        if (count != 9) {
            throw new IOException("Expected 9 fixtures, found " + count);
        }
        System.out.printf("Java OK (%d cases, %d iterations per operation)%n", count, iterations);
    }

    private static <T extends MessageLite> void check(String label, int id, List<byte[]> legacy, byte[] protobuf,
                                                      Parser<T> parser, ServiceWireCodec.DecoderContext context,
                                                      boolean measure, int iterations, boolean protobufFirst) throws IOException {
        byte[] header = {0x5a, 0x4d, 1, (byte) id, 0};
        var legacyValue = ServiceWireCodec.decodeCommand(legacy, context);
        var legacyEncoded = ServiceWireCodec.encodeCommandFrames(legacyValue, context);
        if (!Arrays.deepEquals(legacy.toArray(), legacyEncoded.toArray())) {
            throw new IOException(label + " legacy round trip");
        }
        T protobufValue = decodeProto(parser, header, protobuf);
        byte[] protobufEncoded = encodeProto(header, protobufValue);
        if (!Arrays.equals(protobuf, protobufEncoded) || !protobufValue.equals(decodeProto(parser, header, protobufEncoded))) {
            throw new IOException(label + " protobuf round trip");
        }
        Runnable legacyOperations = () -> {
            try {
                loop(label + " legacy encode", measure, iterations, () -> ServiceWireCodec.encodeCommandFrames(legacyValue, context));
                loop(label + " legacy decode", measure, iterations, () -> ServiceWireCodec.decodeCommand(legacyEncoded, context));
            } catch (IOException error) { throw new RuntimeException(error); }
        };
        Runnable protobufOperations = () -> {
            try {
                loop(label + " protobuf encode", measure, iterations, () -> encodeProto(header, protobufValue));
                loop(label + " protobuf decode", measure, iterations, () -> decodeProto(parser, header, protobufEncoded));
            } catch (IOException error) { throw new RuntimeException(error); }
        };
        if (protobufFirst) { protobufOperations.run(); legacyOperations.run(); }
        else { legacyOperations.run(); protobufOperations.run(); }
    }

    private static byte[] encodeProto(byte[] header, MessageLite value) throws IOException {
        byte[] frame = Arrays.copyOf(header, header.length + value.getSerializedSize());
        var output = com.google.protobuf.CodedOutputStream.newInstance(frame, header.length, frame.length - header.length);
        value.writeTo(output);
        output.checkNoSpaceLeft();
        return frame;
    }

    private static <T extends MessageLite> T decodeProto(Parser<T> parser, byte[] header, byte[] frame) throws IOException {
        if (frame.length < header.length || !Arrays.equals(header, 0, header.length, frame, 0, header.length)) {
            throw new IOException("Invalid protobuf header");
        }
        return parser.parseFrom(frame, header.length, frame.length - header.length);
    }

    private static void loop(String label, boolean measure, int iterations, Operation<?> operation) throws IOException {
        Object sink = null;
        if (measure) {
            for (int i = 0; i < 100; i++) {
                sink = operation.run();
            }
        }
        long start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            sink = operation.run();
        }
        long elapsed = System.nanoTime() - start;
        result = sink;
        if (measure) {
            System.out.printf(Locale.ROOT, "%s %.3f%n", label, elapsed / (1000.0 * iterations));
        }
    }
}
