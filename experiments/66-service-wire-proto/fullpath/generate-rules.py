#!/usr/bin/env python3
"""Emit typed pass 5 validators for the measured command and reply contexts."""
import re
import sys
from pathlib import Path

# Rule names and bounds follow p66d validator-rules.md with the p66k path remaps.
# @ is a generated accessor, ? tests presence, # counts bytes and ^ reads an enum number.
rules = {}


# Commands whose payload frame is checked together with the head: the validator takes payloadFrame (frame present).
payload_rules = set()


def validator(name, fields):
    rules[name] = fields


def payload_descriptor():
    """Pass 5 (O-17): packet name and content type are in the head; presence <=> payload frame present."""
    payload_rules.add(current)
    return [
        ("payload-descriptor", "?payload_descriptor == payloadFrame"),
        ("packet-name", "!?payload_descriptor || text(@payload_descriptor.packet_name, 1, 255)"),
        ("content-type", "!?payload_descriptor || text(@payload_descriptor.content_type, 1, 255)"),
    ]


for name, field in (("ActorRouteFence", "actor"), ("SpotRouteFence", "spot")):
    validator(name, [
        ("text8", f"text(@{field}_id, 1, 255)"),
        ("nonzero-u64", f"nz(@{field}_object_generation)"),
        ("rid", "rid(@target_node_rid)"),
        ("nonzero-u64", "nz(@target_node_generation) && nz(@expected_authority_owner_generation) && nz(@expected_owner_lease_generation)"),
    ])

for name, field in (("OperationId", "operation-id"), ("RelocationId", "relocation-id")):
    validator(name, [("u64", "?high && ?low"), (field, "nonzeroPair(@high, @low)")])

validator("OptionalActorRef", [
    ("optional-text8", "?actor_id && text(@actor_id, 0, 255)"),
    ("OptionalActorRef", "?generation == (#actor_id != 0)"),
    ("nonzero-u64", "!?generation || nz(@generation)"),
])
validator("OptionalBoundSessionTail", [
    ("rid", "rid(@source_session_rid)"),
    ("nonzero-u64", "nz(@source_binding_generation) && nz(@source_session_sequence)"),
])
for name in ("ActorSend", "ActorRequest"):
    current = name
    validator(name, ([("nonzero-u64", "nz(@correlation)")] if name == "ActorRequest" else []) + [
        ("operation-id", "?operation"),
        ("", "validateOperationId(@operation)"),
        ("u8", "?message_follow_hop_count"),
        (name, "small(@message_follow_hop_count, 8)"),
        ("optional-actor-ref", "?source_actor"),
        ("", "validateOptionalActorRef(@source_actor)"),
        ("actor-route-fence", "?target_actor"),
        ("", "validateActorRouteFence(@target_actor)"),
        ("", "if (?bound_session_tail) validateOptionalBoundSessionTail(@bound_session_tail)"),
        ("", "if (?metadata) validateMetadata(@metadata)"),
    ] + payload_descriptor())
current = "ActorJoin"
validator("ActorJoin", [
    ("nonzero-u64", "nz(@correlation)"),
    ("bool8", "?entry"),
    ("actor-route-fence", "?actor"),
    ("", "validateActorRouteFence(@actor)"),
    ("spot-route-fence", "?target_spot"),
    ("", "validateSpotRouteFence(@target_spot)"),
] + payload_descriptor())
current = "Reply"
validator("Reply", [
    ("nonzero-u64", "nz(@correlation)"),
    ("request-terminal-result", "^terminal_result == 1 || (^terminal_result >= 102 && ^terminal_result <= 114)"),
    ("framework-error-code", "(^failure_code >= 1 && ^failure_code <= 23) || (^failure_code >= 34 && ^failure_code <= 36)"),
    ("terminal-failure-integrity", "terminalFailure(^terminal_result, ^failure_code)"),
    ("request-specific-tail", "?tail && ?tail.otherwise_case"),
] + payload_descriptor())
validator("RelocationCoordinatorFence", [
    ("text8", "text(@coordinator_owner_id, 1, 255)"),
    ("nonzero-u64", "nz(@coordinator_lease_generation) && nz(@coordinator_node_generation)"),
    ("rid", "rid(@coordinator_node_rid)"),
    ("authority-store-version", "text(@expected_authority_store_version, 1, 4096)"),
])
validator("RelocationTargetFence", [
    ("text8", "text(@target_owner_id, 1, 255)"),
    ("nonzero-u64", "nz(@target_owner_lease_generation) && nz(@target_node_generation)"),
    ("rid", "rid(@target_node_rid)"),
])
validator("RelocationObjectIdentity", [
    ("relocation-object-identity", "?case_1 || ?case_2 || ?case_3"),
    ("text8", "!?case_1 || text(@case_1.actor_id, 1, 255)"),
    ("nonzero-u64", "!?case_1 || (nz(@case_1.actor_object_generation) && nz(@case_1.expected_authority_owner_generation))"),
    ("text8", "!?case_2 || text(@case_2.spot_id, 1, 255)"),
    ("nonzero-u64", "!?case_2 || (nz(@case_2.spot_object_generation) && nz(@case_2.expected_authority_owner_generation))"),
    ("text8", "!?case_3 || (text(@case_3.spot_id, 1, 255) && text(@case_3.instance_type, 1, 255))"),
    ("nonzero-u64", "!?case_3 || nz(@case_3.object_generation)"),
])
validator("RelocationPrepare", [
    ("relocation-id", "?relocation"),
    ("", "validateRelocationId(@relocation)"),
    ("nonzero-u64", "nz(@target_attempt_generation) && nz(@source_node_generation) && nz(@deadline_unix_ms)"),
    ("relocation-coordinator-fence", "?coordinator"),
    ("", "validateRelocationCoordinatorFence(@coordinator)"),
    ("relocation-target-fence", "?target"),
    ("", "validateRelocationTargetFence(@target)"),
    ("relocation-role", "^initiator_role >= 2 && ^initiator_role <= 4"),
    ("relocation-object-identity", "?object"),
    ("", "validateRelocationObjectIdentity(@object)"),
    ("rid", "rid(@source_node_rid)"),
    ("relocation-logical-length", "?payload_total_length && logicalLength(@payload_total_length)"),
    ("relocation-chunk-count", "?payload_chunk_count && small(@payload_chunk_count, 4096)"),
    ("u32", "?payload_checksum_crc32c"),
    ("application-version", "?application_version && applicationVersion(@application_version)"),
])

# C# uses null for presence of generated message fields and HasX for explicit scalars.
scalar = set("high low actor_id generation entry message_follow_hop_count payload_total_length payload_chunk_count payload_checksum_crc32c application_version".split())


def pascal(field):
    return "".join(word.title() for word in field.split("_"))


def render(expression, lang):
    def access(match):
        op, route = match.groups()
        *parents, field = route.split(".")
        fields = parents + [field]
        if lang == "cpp":
            owner = "value" + "".join(f".{p}()" for p in parents)
            read = f"{owner}.{field}()"
            if op == "?":
                return f"{owner}.has_{field}()"
            return {"@": read, "#": f"{read}.size()", "^": f"static_cast<int>({read})"}[op]
        if lang == "java":
            owner = "value" + "".join(f".get{pascal(p)}()" for p in parents)
            read = f"{owner}.get{pascal(field)}()"
            if op == "?":
                return f"{owner}.has{pascal(field)}()"
            return {"@": read, "#": f"{read}.length()", "^": f"{owner}.get{pascal(field)}Value()"}[op]
        if lang == "cs":
            owner = "value" + "".join("." + pascal(p) for p in parents)
            read = f"{owner}.{pascal(field)}"
            if op == "?":
                return f"{owner}.Has{pascal(field)}" if field in scalar else f"({read} != null)"
            return {"@": read, "#": f"{read}.Length", "^": f"(int){read}"}[op]
        fields = [f if re.fullmatch(r"case_\d+", f) else pascal(f).replace("Crc32C", "Crc32c") for f in fields]
        read = "value." + ".".join(f[0].lower() + f[1:] for f in fields)
        return {"@": read, "#": f"{read}.length", "^": read,
                "?": f"Object.hasOwn({read.rsplit('.', 1)[0]}, '{read.rsplit('.', 1)[1]}')"}[op]

    return re.sub(r"([@?#^])([a-z][a-z0-9_.]*)", access, expression)


lang = sys.argv[1]
target = Path(sys.argv[2])
lines = []
if lang == "cs":
    lines += ["using Zlink.Framework.Runtime.Protocol.ServiceWireV1;", "static partial class FullPath", "{"]
if lang == "java":
    lines += ["package systems.zlink.framework.runtime.internal.service;",
              "import zlink.framework.service.v1.ServiceWireV1.*;",
              "import static systems.zlink.framework.runtime.internal.service.FullPath.*;",
              "final class Rules {"]
for name, checks in rules.items():
    if lang == "cpp":
        signature = f"void validate{name}(const spb::{name}& value" + (", bool payloadFrame)" if name in payload_rules else ")")
    elif lang == "js":
        signature = f"function validate{name}(value" + (", payloadFrame)" if name in payload_rules else ")")
    else:
        flag = "boolean" if lang == "java" else "bool"
        signature = f"static void validate{name}({name} value" + (f", {flag} payloadFrame)" if name in payload_rules else ")")
    lines.append(signature + " {")
    for rule, expression in checks:
        code = render(expression, lang)
        lines.append(f'    check({code}, "{rule}");' if rule else f"    {code};")
    lines += ["}", ""]
if lang == "js":
    lines.append("module.exports = ({check, text, rid, nz, small, nonzeroPair, logicalLength, applicationVersion, terminalFailure, validateMetadata}) => {")
    # Pass bindings lexically to generated methods.
    lines = lines[-1:] + lines[:-1]
    lines.append("return {" + ", ".join("validate" + name for name in rules) + "};")
    lines.append("};")
elif lang in ("java", "cs"):
    lines.append("}")
target.write_text("\n".join(lines) + "\n")
