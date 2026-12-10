#!/usr/bin/env python3
"""Compare the selected legacy command blocks with the complete experiment protobuf output."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent
WIRE = ROOT.parents[1] / "framework/runtime/wire/generated"
COMMANDS = (
    ("hello_1", "admit_2", "Hello1", "Admit2", "Hello", "Admit"),
    ("actorJoin_28", "actorLeft_29", "ActorJoin28", "ActorLeft29", "ActorJoin", "ActorLeft"),
    ("relocationPrepare_40", "sessionRelocationSeal_42", "RelocationPrepare40",
     "SessionRelocationSeal42", "RelocationPrepare", "SessionRelocationSeal"),
)


def line(source, prefix):
    matches = [index for index, item in enumerate(source) if item.startswith(prefix.encode())]
    if len(matches) != 1:
        raise ValueError(f"Expected one line starting with {prefix!r}, found {len(matches)}")
    return matches[0]


def block(source, start, end):
    lines = source[line(source, start):line(source, end)]
    while lines and not lines[-1].strip():
        lines.pop()
    return b"".join(lines)


def legacy_blocks(language, path):
    source = path.read_bytes().splitlines(keepends=True)
    for cpp, cpp_next, cs, cs_next, name, next_name in COMMANDS:
        if language == "cpp":
            yield block(source, f"struct {cpp}_t {{", f"struct {cpp_next}_t {{")
        elif language == "dotnet":
            model = source[line(source, f"    internal readonly record struct {cs}(")]
            yield model + block(source, f"    internal static {cs} Decode{cs}Header(",
                                 f"    internal static {cs_next} Decode{cs_next}Header(")
        elif language == "java":
            model = source[line(source, f"  record {name}Command(")]
            decode = block(source, f"  private static {name}Command decode{name}Command(",
                           f"  private static {next_name}Command decode{next_name}Command(")
            encode = block(source, f"  private static List<byte[]> encode{name}Command(",
                           f"  private static List<byte[]> encode{next_name}Command(")
            yield model + decode + encode
        else:
            yield block(source, f"export type {name}Command =", f"export type {next_name}Command =")


def counts(data):
    lines = data.count(b"\n")
    return f"{lines}/{len(data)}"


for language, path in (
    ("cpp", "cpp/service_wire_codec_infrastructure.hpp"),
    ("dotnet", "dotnet/ServiceWireCodec.g.cs"),
    ("java", "jvm/ServiceWireCodec.java"),
    ("node", "node/service_wire_codec.generated.ts"),
):
    selected = list(legacy_blocks(language, WIRE / path))
    proto_files = sorted(file for file in (ROOT / "generated" / language).rglob("*") if file.is_file())
    protobuf = b"".join(file.read_bytes() for file in proto_files)
    print(language, *(counts(item) for item in selected), f"1/{counts(b''.join(selected))}",
          f"{len(proto_files)}/{counts(protobuf)}", sep="\t")
