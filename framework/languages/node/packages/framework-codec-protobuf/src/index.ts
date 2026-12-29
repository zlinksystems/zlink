import type {
  ZlinkStreamEncodedPayload,
  ZlinkStreamPayloadCodec
} from '@zlink-systems/stream-connector';
import { ZlinkStreamCodec, ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import {
  isProtobufReflectionTypeLike,
  rejectProtobufInside
} from '@zlink-systems/stream-wire/internal/json';

export const ZLINK_PROTOBUF_CONTENT_TYPE = ZlinkStreamContentType.Protobuf;
export const zlinkStreamProtobufCodecName = 'protobuf';

export interface ProtobufType<T> {
  encode(message: T): { finish(): Uint8Array };
  decode(reader: Uint8Array): T;
}

export interface ProtobufEnvelopeCodecOptions {
  encode(payload: unknown, context?: ProtobufEncodeContext | Function): ZlinkStreamEncodedPayload;
  decode<TPayload = unknown>(payload: ZlinkStreamEncodedPayload, messageType?: Function): TPayload;
}

export type ProtobufMessageDirection = 'Request' | 'Response' | 'Error' | 'Send';

export interface ProtobufEncodeContext {
  readonly messageType?: Function;
  readonly packetName?: string;
  readonly direction: ProtobufMessageDirection;
}

export type ZlinkStreamProtobufEnvelopeCodec = ZlinkStreamPayloadCodec & {
  encode(payload: unknown, context?: ProtobufEncodeContext | Function): ZlinkStreamEncodedPayload;
};

export function createZlinkStreamProtobufCodec<T>(type: ProtobufType<T>): ZlinkStreamPayloadCodec {
  return {
    encode(payload: unknown, messageType?: Function): ZlinkStreamEncodedPayload {
      const payloadType = (messageType ?? inferMessageType(payload)) as
        (Function & Partial<ProtobufType<T>>) | undefined;
      return toProto(
        payload as T,
        payloadType === undefined ? type : (payloadType as ProtobufType<T>),
        payloadType
      );
    },
    decode<TPayload = unknown>(
      payload: ZlinkStreamEncodedPayload,
      messageType?: Function
    ): TPayload {
      return fromProto(payload, (messageType ?? type) as unknown as ProtobufType<TPayload>);
    }
  };
}

export function createZlinkStreamProtobufEnvelopeCodec(
  options: ProtobufEnvelopeCodecOptions
): ZlinkStreamProtobufEnvelopeCodec {
  return {
    encode(
      payload: unknown,
      context?: ProtobufEncodeContext | Function
    ): ZlinkStreamEncodedPayload {
      return options.encode(payload, context);
    },
    decode<TPayload = unknown>(
      payload: ZlinkStreamEncodedPayload,
      messageType?: Function
    ): TPayload {
      return options.decode<TPayload>(payload, messageType);
    }
  };
}

export function toProto<T>(
  value: T,
  type: ProtobufType<T>,
  messageType?: Function
): ZlinkStreamEncodedPayload {
  if (!hasProtobufCodec(type) || !isMessageItself(value, type)) {
    rejectProtobufInside(value, 'Protobuf Stream codec');
    throw new TypeError(
      'Protobuf Stream codec requires a value of the supplied Protobuf message type.'
    );
  }
  return {
    codec: ZlinkStreamCodec.Protobuf,
    payload: type.encode(value).finish(),
    messageType: messageType ?? inferMessageType(value)
  };
}

export function fromProto<T>(payload: ZlinkStreamEncodedPayload, type: ProtobufType<T>): T {
  ensureProtobuf(payload);
  if (!hasProtobufCodec(type)) {
    throw new TypeError(
      'Protobuf Stream codec requires a message type with encode and decode functions.'
    );
  }
  return type.decode(payload.payload);
}

function isMessageItself(value: unknown, type: unknown): boolean {
  const expected = isProtobufReflectionTypeLike(type) ? type.ctor : type;
  if (typeof expected !== 'function' || value === null || typeof value !== 'object') {
    return false;
  }
  if (value instanceof expected) {
    return true;
  }
  if (!isPlainObject(value)) {
    return false;
  }
  if (isProtobufReflectionTypeLike(type)) {
    if (
      Object.keys(value).some((field) => !Object.prototype.hasOwnProperty.call(type.fields, field))
    ) {
      return false;
    }
    const verify = (type as typeof type & { verify?: unknown }).verify;
    return typeof verify === 'function' && verify.call(type, value) === null;
  }

  const staticType = expected as Function & {
    fromObject?: (object: Record<string, unknown>) => object;
    verify?: (object: Record<string, unknown>) => string | null;
  };
  const prototype = staticType.prototype as Record<string, unknown> | undefined;
  const fields =
    prototype === undefined
      ? undefined
      : new Set(Object.keys(prototype).filter((field) => typeof prototype[field] !== 'function'));
  if (
    fields === undefined ||
    typeof staticType.verify !== 'function' ||
    Object.keys(value).length === 0 ||
    Object.keys(value).some((field) => !fields.has(field)) ||
    staticType.verify(value as Record<string, unknown>) !== null
  ) {
    return false;
  }
  staticType.fromObject?.(value as Record<string, unknown>);
  return true;
}

function isPlainObject(value: object): boolean {
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function hasProtobufCodec(value: unknown): value is ProtobufType<unknown> {
  return (
    (typeof value === 'function' || (typeof value === 'object' && value !== null)) &&
    typeof (value as ProtobufType<unknown>).encode === 'function' &&
    typeof (value as ProtobufType<unknown>).decode === 'function'
  );
}

function ensureProtobuf(payload: ZlinkStreamEncodedPayload): void {
  if (payload.codec !== ZlinkStreamCodec.Protobuf) {
    throw new Error(`Stream payload codec is ${payload.codec}, not Protobuf.`);
  }
}

function inferMessageType(value: unknown): Function | undefined {
  if (value === null || value === undefined) {
    return undefined;
  }
  const constructor = (value as { constructor?: Function }).constructor;
  return constructor !== Object && hasProtobufCodec(constructor) ? constructor : undefined;
}
