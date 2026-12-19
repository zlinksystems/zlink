import {
  decodeRecord,
  encodeRecord,
  encodeRecordMessage,
  RecordKind,
  type RecordMessage,
  type RecordMessageAllocator,
  type RecordPayloadWriter
} from './record-envelope';
import type { ServiceWireCommand } from './service-wire-constants';
import { ServiceWireProtocolError, type ServiceApplicationPayload } from './service-wire-m6a-codec';
import { Reader, type IConversionOptions, Writer } from 'protobufjs/minimal';
import type Long from 'long';
import { zlink } from '../protocol/generated/service-wire-v1';
import {
  validators,
  type ValidationError,
  type ValidatorContext
} from '../protocol/generated/service_wire_validator.generated';

const schema = zlink.framework.service.v1;
export type ServiceWireMessage = keyof typeof validators;
export type ServiceWireValue = Record<string, unknown>;

/** Required fields of a validated protobuf projection with longs converted to bigint. */
export type RequiredServiceWireFields<T> = {
  [Field in Exclude<keyof T, '$unknowns'>]-?: NonNullable<T[Field]> extends number | Long
    ? Long extends NonNullable<T[Field]>
      ? bigint
      : NonNullable<T[Field]>
    : NonNullable<T[Field]> extends Uint8Array
      ? Uint8Array
      : NonNullable<T[Field]> extends object
        ? RequiredServiceWireFields<NonNullable<T[Field]>>
        : NonNullable<T[Field]>;
};

interface MessageCodec {
  decode(reader: Reader | Uint8Array, length?: number, ...context: unknown[]): unknown;
  encode(message: unknown, writer?: Writer, depth?: number): Writer;
  fromObject(value: ServiceWireValue): unknown;
  toObject(message: unknown, options: IConversionOptions): ServiceWireValue;
}

function messageCodec(name: string): MessageCodec {
  let codec: unknown = schema;
  for (const part of name.split('.')) {
    codec = (codec as Record<string, unknown>)[part];
  }
  return codec as MessageCodec;
}

const receivedMessages = new WeakMap<object, Uint8Array>();

// The generated decoder supplies the body position and length after reading the
// field tag and delimiter. Keep that view through its generated projection.
for (const name of [
  'FrozenRecord',
  'MetadataFrame',
  'JoinRelocationSavedWorkMetadata',
  'CreationOperationTerminalV2',
  'InstanceActivationRecoveryV2',
  'MessageFollowRouteV1',
  'DescriptorExtension',
  'ServiceAdmission'
] as const) {
  const codec = messageCodec(name);
  const { decode, toObject } = codec;
  const decodedBytes = new WeakMap<object, Uint8Array>();
  codec.decode = (input, length, ...context) => {
    const reader = input instanceof Reader ? input : Reader.create(input);
    const start = reader.pos;
    const message = decode(reader, length, ...context) as object;
    decodedBytes.set(message, reader.buf.subarray(start, reader.pos));
    return message;
  };
  codec.toObject = (message, options) => {
    const value = toObject(message, options);
    const bytes = decodedBytes.get(message as object);
    if (bytes !== undefined) receivedMessages.set(value, bytes);
    return value;
  };
}

export function receivedServiceWireBytes(
  message: object | null | undefined
): Uint8Array | undefined {
  return message == null ? undefined : receivedMessages.get(message);
}

// A generated ldelim can shift its body when the length prefix grows.
class ServiceWireFieldWriter extends Writer {
  private readonly forks: number[] = [];
  private readonly fields = new Map<string, { start: number; length: number }>();

  constructor(readonly fieldTypes: readonly ServiceWireMessage[]) {
    super();
  }

  capture(name: ServiceWireMessage, encode: () => void): void {
    const start = this.pos;
    encode();
    this.fields.set(name, { start, length: this.pos - start });
  }

  override fork(): this {
    super.fork();
    this.forks.push(this.pos);
    return this;
  }

  override ldelim(): this {
    const previous = this.pos;
    const body = this.forks.pop()!;
    super.ldelim();
    const shift = this.pos - previous;
    if (shift !== 0) {
      for (const field of this.fields.values()) {
        if (body <= field.start) field.start += shift;
      }
    }
    return this;
  }

  fieldBytes(name: ServiceWireMessage, head: Uint8Array): Uint8Array {
    const field = this.fields.get(name);
    return field === undefined
      ? head.subarray(0, 0)
      : head.subarray(field.start, field.start + field.length);
  }

  fieldLength(name: string): number | undefined {
    return this.fields.get(name)?.length;
  }
}

const encodedSizeFields = ['ServiceAdmission', 'DescriptorExtension'] as const;

for (const name of [
  'FrozenRecord',
  'JoinRelocationSavedWorkMetadata',
  ...encodedSizeFields
] as const) {
  const codec = messageCodec(name);
  const { encode } = codec;
  codec.encode = (message, writer, depth) => {
    if (!(writer instanceof ServiceWireFieldWriter) || !writer.fieldTypes.includes(name)) {
      return encode(message, writer, depth);
    }
    writer.capture(name, () => encode(message, writer, depth));
    return writer;
  };
}

function finishServiceWireWriter(writer: Writer): Buffer {
  const buffer = writer.finish(true);
  return Buffer.from(buffer.buffer, buffer.byteOffset, buffer.byteLength);
}

export function encodeServiceWireMessageWithFieldBytes(
  name: ServiceWireMessage,
  value: ServiceWireValue,
  fieldType: 'FrozenRecord' | 'JoinRelocationSavedWorkMetadata'
): { bytes: Buffer; fieldBytes: Uint8Array } {
  const writer = new ServiceWireFieldWriter([fieldType]);
  serviceWireWriter(name, value, writer);
  const bytes = finishServiceWireWriter(writer);
  return { bytes, fieldBytes: writer.fieldBytes(fieldType, bytes) };
}

export function encodeValidatedServiceWireMessage(
  name: ServiceWireMessage,
  value: ServiceWireValue,
  context: ValidatorContext = {}
): Buffer {
  const writer = new ServiceWireFieldWriter(encodedSizeFields);
  serviceWireWriter(name, value, writer);
  validateServiceWireMessage(name, value, {
    ...context,
    serializedSize: (type) =>
      type === name ? writer.pos : (writer.fieldLength(type) ?? Number.NaN)
  });
  return finishServiceWireWriter(writer);
}

export class ServiceWireParseError extends ServiceWireProtocolError {
  constructor(message: ServiceWireMessage, cause: unknown) {
    super(`Could not parse service wire ${message}.`, { cause });
    this.name = 'ServiceWireParseError';
  }
}

export class ServiceWireValidationError extends ServiceWireProtocolError {
  readonly rule: string;
  readonly field: string;

  constructor(
    { rule, field }: ValidationError,
    readonly record?: ServiceWireValue
  ) {
    super(`Service wire validation failed for ${field} (${rule}).`);
    this.name = 'ServiceWireValidationError';
    this.rule = rule;
    this.field = field;
  }
}

export function parseServiceWireMessage(
  name: ServiceWireMessage,
  bytes: Uint8Array
): ServiceWireValue {
  const codec = messageCodec(name);
  const reader = Reader.create(bytes);
  reader.discardUnknown = true;
  let message: unknown;
  try {
    message = codec.decode(reader);
  } catch (cause) {
    throw new ServiceWireParseError(name, cause);
  }
  return codec.toObject(message, { longs: BigInt, oneofs: true });
}

function serviceWireWriter(name: string, value: ServiceWireValue, writer?: Writer): Writer {
  const codec = messageCodec(name);
  return codec.encode(codec.fromObject(value), writer);
}

export function encodeServiceWireMessage(
  name: ServiceWireMessage,
  value: ServiceWireValue
): Uint8Array {
  return serviceWireWriter(name, value).finish();
}

export function encodeDelimitedServiceWireMessage(
  name: ServiceWireMessage,
  value: ServiceWireValue
): Uint8Array {
  return serviceWireWriter(name, value).ldelim().finish();
}

export function validateServiceWireMessage(
  name: ServiceWireMessage,
  value: ServiceWireValue,
  context: ValidatorContext,
  record?: ServiceWireValue
): void {
  // The generated entry points describe valid contexts in their types. The validator
  // also accepts incomplete contexts so it can report the rule that rejects them.
  const validate = validators[name] as (
    value: ServiceWireValue,
    context: ValidatorContext
  ) => ValidationError | null;
  const error = validate(value, {
    serializedSize: (_type, message) => receivedServiceWireBytes(message)?.byteLength ?? Number.NaN,
    ...context
  });
  if (error !== null) throw new ServiceWireValidationError(error, record);
}

export function decodeServiceWireFields(
  parts: readonly Uint8Array[],
  context: Omit<ValidatorContext, 'payloadBytes'> = {}
): { value: ServiceWireValue; payload: Uint8Array | undefined } {
  const head = parts.at(0);
  if (head === undefined) throw new ServiceWireParseError('ServiceRecord', 'Missing head.');
  return decodeServiceWireContent(head, parts.at(1), context);
}

export function decodeServiceWireRecord<T extends Uint8Array | { data(): Uint8Array }>(
  parts: readonly T[],
  context: Omit<ValidatorContext, 'payloadBytes'> = {}
): {
  value: ServiceWireValue;
  head: Buffer;
  payload: Buffer | undefined;
} {
  const { head, payload } = decodeServiceWireEnvelope(parts);
  const decoded = decodeServiceWireContent(head, payload, context);
  return { value: decoded.value, head, payload: decoded.payload };
}

function decodeServiceWireContent<T extends Uint8Array>(
  head: Uint8Array,
  bytes: T | undefined,
  context: ValidatorContext
): { value: ServiceWireValue; payload: T | undefined } {
  const value = parseServiceWireMessage('ServiceRecord', head);
  const body = value[value.command as string] as ServiceWireValue | undefined;
  const frozen = body?.record as ServiceWireValue | undefined;
  const fields = frozen?.body as ServiceWireValue | undefined;
  const frozenBody = fields?.[fields.selectedCase as string] as ServiceWireValue | undefined;
  const payload =
    bytes?.byteLength === 0 &&
    body?.payloadDescriptor == null &&
    frozenBody?.payloadDescriptor == null
      ? undefined
      : bytes;
  validateServiceWireMessage(
    'ServiceRecord',
    value,
    { ...context, payloadBytes: bytes?.byteLength ?? 0 },
    value
  );
  return { value, payload };
}

export function decodeServiceWireEnvelope<T extends Uint8Array | { data(): Uint8Array }>(
  parts: readonly T[]
): {
  head: Buffer;
  payload: Buffer;
} {
  try {
    return decodeRecord(parts, RecordKind.Service);
  } catch (error) {
    throw new ServiceWireParseError('ServiceRecord', error);
  }
}

export function encodeServiceWireRecord<T extends RecordMessage>(
  allocate: RecordMessageAllocator<T>,
  parts: readonly (Uint8Array | string | RecordPayloadWriter)[]
): readonly [T] {
  const head = parts.at(0);
  if (!(head instanceof Uint8Array))
    throw new TypeError('ServiceRecord requires protobuf head bytes.');
  return [encodeRecordMessage(allocate, RecordKind.Service, head, parts.at(1))];
}

export function encodeServiceWireFields(
  parts: readonly (Uint8Array | string | RecordPayloadWriter)[]
): readonly [Buffer] {
  const head = parts.at(0);
  if (!(head instanceof Uint8Array))
    throw new TypeError('ServiceRecord requires protobuf head bytes.');
  return [encodeRecord(RecordKind.Service, head, parts.at(1))];
}

export function encodeServiceRecord(
  command: keyof typeof ServiceWireCommand,
  body: ServiceWireValue
): Buffer {
  const bytes = encodeServiceWireMessage('ServiceRecord', { [command]: body });
  return Buffer.isBuffer(bytes)
    ? bytes
    : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

export function serviceApplicationPayload(
  body: ServiceWireValue,
  payload: Uint8Array
): ServiceApplicationPayload {
  const { packetName, contentType } = body.payloadDescriptor as Pick<
    ServiceApplicationPayload,
    'packetName' | 'contentType'
  >;
  return { packetName, contentType, payload };
}
