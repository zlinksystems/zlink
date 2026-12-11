import type { ServiceWireCommand } from './service-wire-constants.generated';
import { ServiceWireProtocolError, type ServiceApplicationPayload } from './service-wire-m6a-codec';
import { Reader, type IConversionOptions, type Writer } from 'protobufjs/minimal';
import { zlink } from '../protocol/generated/service-wire-v1';
import {
  validators,
  type ValidationError,
  type ValidatorContext
} from '../protocol/generated/service_wire_validator.generated';

const schema = zlink.framework.service.v1;
export type ServiceWireMessage = keyof typeof validators;
export type ServiceWireValue = Record<string, unknown>;

interface MessageCodec {
  decode(reader: Reader): unknown;
  encode(message: unknown): Writer;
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

function serviceWireWriter(name: string, value: ServiceWireValue): Writer {
  const codec = messageCodec(name);
  return codec.encode(codec.fromObject(value));
}

export function encodeServiceWireMessage(
  name: ServiceWireMessage,
  value: ServiceWireValue
): Uint8Array {
  return serviceWireWriter(name, value).finish();
}

export function serviceWireEncodedSize(name: string, value: ServiceWireValue): number {
  return serviceWireWriter(name, value).len;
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
  const error = validate(value, { serializedSize: serviceWireEncodedSize, ...context });
  if (error !== null) throw new ServiceWireValidationError(error, record);
}

export function decodeServiceWireRecord(
  parts: readonly Uint8Array[],
  context: Omit<ValidatorContext, 'frameCount' | 'payloadBytes'> = {}
): { value: ServiceWireValue; payload: Uint8Array | undefined } {
  const head = parts.at(0);
  const payload = parts.at(1);
  if (head === undefined) throw new ServiceWireParseError('ServiceRecord', 'Missing head frame.');
  const value = parseServiceWireMessage('ServiceRecord', head);
  validateServiceWireMessage(
    'ServiceRecord',
    value,
    { ...context, frameCount: parts.length, payloadBytes: payload?.byteLength },
    value
  );
  return { value, payload };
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
    ServiceApplicationPayload, 'packetName' | 'contentType'
  >;
  return { packetName, contentType, payload };
}
