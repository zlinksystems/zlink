# SPDX-License-Identifier: LicenseRef-Zlink
"""Validate fixture payloads against the local wire definition."""
import json
import re
import sys
import struct
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PADDED_BASE64 = re.compile(r'(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?')


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f'duplicate property: {key}')
        result[key] = value
    return result


def check(value, kind, definition, path, payload_codec=None):
    if kind.endswith('?'):
        if value is None:
            return
        return check(value, kind[:-1], definition, path, payload_codec)
    if kind.endswith('[]'):
        if not isinstance(value, list):
            raise ValueError(f'{path}: expected array')
        for index, item in enumerate(value):
            check(item, kind[:-2], definition, f'{path}[{index}]', payload_codec)
    elif kind in definition['objects']:
        if not isinstance(value, dict):
            raise ValueError(f'{path}: expected object')
        fields = definition['objects'][kind]
        if 'payload_codec' in fields:
            payload_codec = value.get('payload_codec')
        optional = definition.get('optional', {}).get(kind, [])
        for name, field_type in fields.items():
            if name not in value:
                if name in optional:
                    continue
                raise ValueError(f'{path}.{name}: required')
            check(value[name], field_type, definition, f'{path}.{name}', payload_codec)
        if kind == 'View' and int(value['from_tick']) >= int(value['to_tick']):
            raise ValueError(f'{path}: from_tick must be less than to_tick')
    elif kind in definition['enums']:
        if value not in definition['enums'][kind]:
            raise ValueError(f'{path}: expected a declared {kind} name as a JSON string')
    elif kind in ('u64', 'positive_u64', 'i64', 'u16'):
        pattern = r'(?:0|[1-9][0-9]*)' if kind != 'i64' else r'(?:0|-?[1-9][0-9]*)'
        if not isinstance(value, str) or not re.fullmatch(pattern, value):
            raise ValueError(f'{path}: expected canonical decimal string')
        number = int(value)
        lower, upper = (-(2**63), 2**63 - 1) if kind == 'i64' else (0, 2**16 - 1 if kind == 'u16' else 2**64 - 1)
        if not lower <= number <= upper or (kind == 'positive_u64' and number == 0):
            raise ValueError(f'{path}: out of range')
    elif kind == 'string':
        if not isinstance(value, str):
            raise ValueError(f'{path}: expected string')
    elif kind == 'bool':
        if not isinstance(value, bool):
            raise ValueError(f'{path}: expected boolean')
    elif kind == 'game':
        if payload_codec is not None:
            if not isinstance(value, str) or not PADDED_BASE64.fullmatch(value):
                raise ValueError(f'{path}: expected padded base64 for {payload_codec}')
    else:
        raise ValueError(f'unknown definition type: {kind}')


def encode_fields(fields, values, definition, flags=0):
    chunks = []
    for field in fields:
        name = field['name']
        if 'bit' in field and not flags & (1 << field['bit']):
            continue
        value = values[name]
        kind = field['type']
        if kind == 'flags':
            flags = value
        if kind in definition['integers']:
            chunks.append(struct.pack('<' + definition['integers'][kind], value))
        elif kind in ('codec', 'disposition'):
            chunks.append(struct.pack('<B', definition[kind][value]))
        elif kind in ('utf8', 'bytes'):
            data = value.encode('utf-8') if kind == 'utf8' else bytes.fromhex(value)
            chunks.extend((struct.pack('<H', len(data)), data))
        elif kind == 'records':
            chunks.append(struct.pack('<H', len(value)))
            chunks.extend(encode_fields(definition['record'], record, definition) for record in value)
        elif kind == 'ids':
            chunks.append(struct.pack('<H', len(value)))
            chunks.extend(struct.pack('<I', item) for item in value)
        elif kind == 'feedback':
            chunks.append(encode_fields(definition['feedback'], value, definition))
        else:
            raise ValueError(f'unknown binary field type: {kind}')
    return b''.join(chunks)


def check_binary():
    definition = json.loads((ROOT / 'wire-v2.json').read_text(encoding='utf-8'), object_pairs_hook=unique)
    vectors = json.loads((ROOT / 'fixtures-v2.json').read_text(encoding='utf-8'), object_pairs_hook=unique)
    failures = 0
    for vector in vectors:
        body = encode_fields(definition['fields'], vector['fields'], definition)
        packet = vector['fields']
        flags = packet['flags']
        valid_flags = not flags & ~63 and (packet['index'] == 0 or not flags & 30)
        valid_reliable = bool(flags & 32) == packet['reliable']
        passed = body == bytes.fromhex(vector['hex']) and valid_flags and valid_reliable
        print(f'{"PASS" if passed else "FAIL"} {vector["name"]}: binary envelope')
        failures += not passed
    print(f'{len(vectors) - failures}/{len(vectors)} binary fixtures passed')
    return failures


def main():
    definition = json.loads((ROOT / 'wire-json.json').read_text(encoding='utf-8'), object_pairs_hook=unique)
    vectors = json.loads((ROOT / 'fixtures.json').read_text(encoding='utf-8'), object_pairs_hook=unique)
    failures = 0
    for vector in vectors:
        try:
            packet = vector['packet']
            if packet not in definition['packets']:
                raise ValueError(f'unknown packet name: {packet}')
            payload = json.loads(vector['payload'], object_pairs_hook=unique,
                                 parse_constant=lambda x: (_ for _ in ()).throw(ValueError(f'invalid JSON: {x}')))
            check(payload, definition['packets'][packet], definition, '$')
            error = None
        except (ValueError, TypeError) as exc:
            error = str(exc)
        passed = (error is None) == vector['valid']
        failures += not passed
        print(f'{"PASS" if passed else "FAIL"} {vector["name"]}: {"accepted" if error is None else "rejected: " + error}')
    print(f'{len(vectors) - failures}/{len(vectors)} passed')
    failures += check_binary()
    return bool(failures)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError) as exc:
        print(f'FAIL definition or fixture: {exc}', file=sys.stderr)
        sys.exit(1)
