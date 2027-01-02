import {
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException
} from '../../contracts/Errors/ZLinkFrameworkException';
import { ZlinkStreamContentType } from '@zlink-systems/stream-wire';
import { isPrototypeKey, rejectProtobufDecode } from '@zlink-systems/stream-wire/internal/json';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { ZLinkBufferMessage as RuntimeMessage } from '../backend/runtime-message';
import { markPayloadEncodeFailure } from '../diagnostics/encode-failure';
import {
  isZLinkMessage,
  ZLinkMessage,
  type Type,
  ZLinkEncodedPayload,
  type ZLinkMessageSerializer
} from '../../contracts';
import type { Message } from '../../contracts/Common/Message';
import {
  createZLinkMessageFromEncoded,
  materializeZLinkMessageValue,
  readZLinkMessageDeclaredType
} from '../../contracts/Common/ZLinkMessage';
import { borrowEncodedPayload } from '../../contracts/Common/encoded-payload-storage';
import { ZLinkConfigurationException } from '../configuration';
import { JSON_CONTENT_TYPE } from '../foundation/service-wire-constants';
import { parseFrameworkJsonV1, stringifyFrameworkJsonV1 } from './framework-json-v1';
import type { ZLinkJsonSchema } from '../../contracts/Handlers/JsonContract';
import { readZLinkPacketJsonContract } from '../../contracts/Handlers/Attributes';
import { readFrameworkPacketJsonContract, resolveFrameworkPacketJsonContract } from './packet-name';
import { isCanonicalCodecContentType } from '../../contracts/Configuration/CodecContentType';
import {
  codecSerializerSelectionsOf,
  matchEveryDeclaredMessageType
} from '../../contracts/Configuration/CodecSerializerSelection';
import {
  FRAMEWORK_PROTOBUF_CONTENT_TYPE,
  frameworkProtobufMessageSerializer,
  frameworkProtobufMessageTypes,
  isProtobufjsGeneratedMessageType
} from './protobuf-payload-codec';

const MAX_DECLARED_TYPE_SELECTIONS = 1024;

export interface ZLinkSerializerRegistryLike {
  readonly serializers: ReadonlyMap<string, ZLinkMessageSerializer>;
}

interface ZLinkSerializerSelectionEntry {
  readonly contentType: string;
  readonly serializer: ZLinkMessageSerializer;
  readonly selector: (declaredType: Type) => boolean;
  readonly fallback: boolean;
}

interface ZLinkSerializerSelectionPlan {
  readonly serializers: readonly ZLinkSerializerSelectionEntry[];
  readonly defaultSerializer: ZLinkSerializerSelectionEntry | undefined;
  select(declaredType: Type | undefined): ZLinkSerializerSelectionEntry | undefined;
}

const noSerializer = Symbol('noSerializer');
export const CHANNEL_JSON_PARSE_OPTIONS = Object.freeze({ rejectPropertyName: isPrototypeKey });
const frameworkJsonReceiveCodec = Symbol('frameworkJsonReceiveCodec');
const defaultReceiveCodecs: ReadonlyMap<
  string,
  typeof frameworkJsonReceiveCodec | ZLinkMessageSerializer
> = new Map<string, typeof frameworkJsonReceiveCodec | ZLinkMessageSerializer>([
  [JSON_CONTENT_TYPE, frameworkJsonReceiveCodec],
  [FRAMEWORK_PROTOBUF_CONTENT_TYPE, frameworkProtobufMessageSerializer]
]);

// Registration maps are created during host configuration and are immutable
// for the runtime lifetime. Compile the candidate list and reverse content
// type lookup once per map so the message path does not allocate arrays or
// scan the registry for every payload.
const serializerSelectionPlans = new WeakMap<object, ZLinkSerializerSelectionPlan>();
const encodedContentTypes = new WeakMap<object, string>();

export interface ZLinkEncodedFrameworkPayload {
  readonly message: Message;
  readonly contentType: string;
}

export function encodeFrameworkPayloadMessage(
  payload: unknown,
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>,
  packetName?: string,
  contractPart: 'payload' | 'reply' = 'payload'
): Message {
  try {
    return encodePayloadMessage(payload, registry, packetName, contractPart);
  } catch (error) {
    throw markPayloadEncodeFailure(error);
  }
}

function encodePayloadMessage(
  payload: unknown,
  registry: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer> | undefined,
  packetName: string | undefined,
  contractPart: 'payload' | 'reply'
): Message {
  let declaredType: Type | undefined;
  if (isZLinkMessage(payload)) {
    if (payload.isEncoded()) {
      const encodedPayload = payload.toEncodedPayload();
      const refCount = (encodedPayload as unknown as { refCount?: () => number }).refCount;
      if (typeof refCount === 'function' && refCount.call(encodedPayload) === 0) {
        throw new TypeError('Cannot encode a closed Message.');
      }
      return rememberContentType(toRuntimeMessage(encodedPayload), ZlinkStreamContentType.Raw);
    }
    declaredType = readZLinkMessageDeclaredType(payload);
    payload = payload.decode();
  }
  if (isMessage(payload)) {
    throw new ZLinkConfigurationException(
      'Raw binding Message is not accepted by the default framework payload API. Use ZLinkMessage.fromEncoded(...) for explicit raw forwarding.'
    );
  }
  if (Buffer.isBuffer(payload) || payload instanceof Uint8Array) {
    throw new ZLinkConfigurationException(
      'Raw Buffer payload is not accepted by the default framework payload API. Wrap a DTO with ZLinkMessage.from(...) or use ZLinkMessage.fromEncoded(...) for explicit raw forwarding.'
    );
  }

  const selected = selectSerializerWithContentType(payload, registry, declaredType);
  if (selected !== undefined) {
    return rememberContentType(
      toRuntimeMessage(selected.serializer.serialize(payload)),
      selected.contentType
    );
  }

  let encoded: string;
  try {
    encoded = stringifyFrameworkJsonV1(
      payload,
      (resolveFrameworkPacketJsonContract(payload, packetName) ??
        (packetName === undefined ? undefined : readZLinkPacketJsonContract(packetName)))?.[
        contractPart
      ]
    );
  } catch (error) {
    if (
      !(error instanceof TypeError || error instanceof RangeError) ||
      !isFrameworkJsonDiagnostic(error)
    ) {
      throw error;
    }
    const type = declaredType ?? outboundBusinessType(payload);
    const message = describeFrameworkJsonError(type?.name ?? packetName, error);
    const options = { cause: error.cause };
    throw error instanceof RangeError
      ? new RangeError(message, options)
      : new TypeError(message, options);
  }
  return rememberContentType(RuntimeMessage.fromOwned(Buffer.from(encoded)), JSON_CONTENT_TYPE);
}

export function encodeFrameworkPayload(
  payload: unknown,
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>,
  packetName?: string,
  contractPart: 'payload' | 'reply' = 'payload'
): ZLinkEncodedFrameworkPayload {
  const message = encodeFrameworkPayloadMessage(payload, registry, packetName, contractPart);
  return { message, contentType: frameworkPayloadContentType(message) };
}

export function frameworkPayloadContentType(message: Message): string {
  return encodedContentTypes.get(message as object) ?? JSON_CONTENT_TYPE;
}

export function decodeFrameworkPayloadMessage<T>(
  message: Message | ZLinkEncodedPayload | Buffer | undefined,
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>,
  type?: Type<T>,
  contentType: string = JSON_CONTENT_TYPE,
  packetName?: string,
  contractPart: 'payload' | 'reply' = 'payload',
  replySource?: 'channel' | 'actor',
  payloadOffset = 0
): T {
  const channelReply = replySource === 'channel';
  if (channelReply && contentType === ZlinkStreamContentType.Raw) {
    const body = message as Buffer | undefined;
    if (body === undefined || body.length <= payloadOffset) {
      return undefined as T;
    }
    return (payloadOffset === 0 ? body : body.subarray(payloadOffset)) as T;
  }
  const codec = receiveCodecFor(
    contentType,
    registry,
    channelReply ? unsupportedChannelContentType : unsupportedContentType
  );
  const protobufPayload = contentType === FRAMEWORK_PROTOBUF_CONTENT_TYPE;
  const protobufReply = replySource !== undefined && protobufPayload;
  if (protobufReply && (type === undefined || !isProtobufjsGeneratedMessageType(type))) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.TypeMismatch,
      'A protobuf reply needs submit(ReplyClass) or yield(ReplyClass) with a generated protobuf class.'
    );
  }
  if (
    (message === undefined && !protobufReply) ||
    (message !== undefined &&
      !protobufPayload &&
      (Buffer.isBuffer(message) ? message.length <= payloadOffset : message.isEmpty()))
  ) {
    return undefined as T;
  }

  message ??= Buffer.alloc(0);
  const decodeType = replySource === undefined || protobufReply ? type : undefined;
  if (codec !== frameworkJsonReceiveCodec) {
    const payload =
      message instanceof ZLinkEncodedPayload
        ? message
        : encodedPayloadFromOwned(
            Buffer.isBuffer(message)
              ? payloadOffset === 0
                ? message
                : message.subarray(payloadOffset)
              : message.data()
          );
    return codec.deserialize(payload, (decodeType ?? Object) as Type<T>);
  }

  const schema = schemaForDecode(decodeType, packetName, contractPart);
  try {
    validateJsonDecodeType(type);
    const text = Buffer.isBuffer(message)
      ? payloadOffset === 0
        ? message.toString()
        : message.toString('utf8', payloadOffset)
      : message.getString('utf8');
    return materializeZLinkMessageValue(
      parseFrameworkJsonV1(
        text,
        channelReply ? CHANNEL_JSON_PARSE_OPTIONS : undefined,
        schema
      ) as T,
      decodeType
    );
  } catch (error) {
    throw frameworkJsonDecodeError(decodeType?.name ?? packetName, error);
  }
}

export function wrapFrameworkPayloadMessage(
  message: Message,
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>,
  contentType: string = JSON_CONTENT_TYPE,
  packetName?: string,
  contractPart: 'payload' | 'reply' = 'payload'
): ZLinkMessage {
  const payload = encodedPayloadFromOwned(message.data());
  return createZLinkMessageFromEncoded(payload, <T>(type?: Type<T>) =>
    decodeFrameworkPayloadMessage(payload, registry, type, contentType, packetName, contractPart)
  );
}

function frameworkJsonDecodeError(messageName: string | undefined, error: unknown): Error {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.PayloadDecodeFailed,
    isFrameworkJsonDiagnostic(error)
      ? `PayloadDecodeFailed: framework payload is not valid JSON. ${describeFrameworkJsonError(messageName, error)}`
      : 'PayloadDecodeFailed: framework payload is not valid JSON.',
    false,
    error
  );
}

function isFrameworkJsonDiagnostic(error: unknown): error is Error {
  return error instanceof Error && error.message.startsWith('framework-json-v1 ');
}

function describeFrameworkJsonError(messageName: string | undefined, error: Error): string {
  const detail = error.message;
  const correction =
    error instanceof TypeError && detail.startsWith("framework-json-v1 value '")
      ? ' Declare a field nullable in the packet schema if it accepts null.'
      : '';
  return messageName === undefined
    ? detail + correction
    : `Message '${messageName}': ${detail}${correction}`;
}

function receiveCodecFor(
  contentType: string,
  registry: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer> | undefined,
  onUnsupported: (contentType: string) => Error
): ZLinkMessageSerializer | typeof frameworkJsonReceiveCodec {
  if (!isCanonicalCodecContentType(contentType)) {
    throw onUnsupported(contentType);
  }
  const registeredCodec = serializerMapOf(registry)?.get(contentType);
  if (registeredCodec !== undefined) return registeredCodec;
  const defaultCodec = defaultReceiveCodecs.get(contentType);
  if (defaultCodec !== undefined) return defaultCodec;
  throw onUnsupported(contentType);
}

function schemaForDecode(
  type: Type<unknown> | undefined,
  packetName: string | undefined,
  contractPart: 'payload' | 'reply'
): ZLinkJsonSchema | undefined {
  const contract =
    type === undefined ? undefined : readFrameworkPacketJsonContract(type, packetName);
  return (contract ??
    (packetName === undefined ? undefined : readZLinkPacketJsonContract(packetName)))?.[
    contractPart
  ];
}

export function selectDefaultSerializer(
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>
): ZLinkMessageSerializer | undefined {
  return serializerSelectionPlanOf(registry)?.defaultSerializer?.serializer;
}

export function selectSerializer(
  value: unknown,
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>,
  declaredType?: Type
): ZLinkMessageSerializer | undefined {
  return selectSerializerWithContentType(value, registry, declaredType)?.serializer;
}

export function selectSerializerWithContentType(
  value: unknown,
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>,
  declaredType?: Type
): ZLinkSerializerSelectionEntry | undefined {
  return serializerSelectionPlanOf(registry)?.select(declaredType ?? outboundBusinessType(value));
}

function serializerSelectionPlanOf(
  registry?: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer>
): ZLinkSerializerSelectionPlan | undefined {
  const serializers = serializerMapOf(registry);
  if (serializers === undefined || serializers.size === 0) {
    return undefined;
  }
  return serializerSelectionPlans.get(serializers) ?? prepareSerializerSelectionPlan(serializers);
}

function prepareSerializerSelectionPlan(
  serializers: ReadonlyMap<string, ZLinkMessageSerializer>
): ZLinkSerializerSelectionPlan {
  const entries: ZLinkSerializerSelectionEntry[] = [];
  const registeredSelections = codecSerializerSelectionsOf(serializers);
  for (const [contentType, serializer] of serializers) {
    const selection = registeredSelections?.get(contentType);
    entries.push({
      contentType,
      serializer,
      selector: selection?.selector ?? matchEveryDeclaredMessageType,
      fallback: selection?.fallback ?? true
    });
  }
  const frozenEntries = Object.freeze(entries);
  const outboundByBusinessType = new WeakMap<
    object,
    ZLinkSerializerSelectionEntry | typeof noSerializer
  >();
  let cachedBusinessTypeCount = 0;
  const defaultSerializer = selectDefaultSerializerFromEntries(frozenEntries);
  const plan: ZLinkSerializerSelectionPlan = {
    serializers: frozenEntries,
    defaultSerializer,
    select: (declaredType) => {
      if (declaredType === undefined) return defaultSerializer;
      const cached = outboundByBusinessType.get(declaredType);
      if (cached !== undefined) {
        return cached === noSerializer ? undefined : cached;
      }
      const selected = selectSerializerFromEntries(frozenEntries, declaredType);
      if (cachedBusinessTypeCount < MAX_DECLARED_TYPE_SELECTIONS) {
        outboundByBusinessType.set(declaredType, selected ?? noSerializer);
        cachedBusinessTypeCount += 1;
      }
      return selected;
    }
  };
  serializerSelectionPlans.set(serializers, plan);
  return plan;
}

function outboundBusinessType(value: unknown): Type | undefined {
  if (value === null || value === undefined) return undefined;
  switch (typeof value) {
    case 'string':
      return String as unknown as Type;
    case 'number':
      return Number as unknown as Type;
    case 'boolean':
      return Boolean as unknown as Type;
    case 'bigint':
      return BigInt as unknown as Type;
    case 'symbol':
      return Symbol as unknown as Type;
    case 'function':
      return Function as unknown as Type;
    case 'object': {
      const constructor = (value as { constructor?: unknown }).constructor;
      return typeof constructor === 'function' ? (constructor as Type) : (Object as Type);
    }
  }
  throw new TypeError('Unsupported payload type.');
}

function selectSerializerFromEntries(
  serializers: readonly ZLinkSerializerSelectionEntry[],
  declaredType: Type
): ZLinkSerializerSelectionEntry | undefined {
  for (let index = serializers.length - 1; index >= 0; index--) {
    const entry = serializers[index]!;
    if (entry.selector(declaredType)) return entry;
  }
  return undefined;
}

function selectDefaultSerializerFromEntries(
  serializers: readonly ZLinkSerializerSelectionEntry[]
): ZLinkSerializerSelectionEntry | undefined {
  for (let index = serializers.length - 1; index >= 0; index--) {
    const entry = serializers[index]!;
    if (entry.fallback) return entry;
  }
  return undefined;
}

export function unsupportedChannelContentType(contentType: string): ZLinkFrameworkException {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.PayloadDecodeFailed,
    `ProtocolError: unsupported channel content type '${contentType}'.`
  );
}

function unsupportedContentType(contentType: string): Error {
  return createInternalFrameworkException(
    ZLinkFrameworkInternalErrorKind.PayloadDecodeFailed,
    `PayloadDecodeFailed: unsupported framework content type '${contentType}'.`
  );
}

function serializerMapOf(
  registry: ZLinkSerializerRegistryLike | ReadonlyMap<string, ZLinkMessageSerializer> | undefined
): ReadonlyMap<string, ZLinkMessageSerializer> | undefined {
  if (registry === undefined) {
    return undefined;
  }
  return 'serializers' in registry ? registry.serializers : registry;
}

function isMessage(value: unknown): value is Message {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { data?: unknown }).data === 'function'
  );
}

function toRuntimeMessage(payload: ZLinkEncodedPayload): Message {
  const owned = borrowEncodedPayload(payload);
  return owned === undefined
    ? RuntimeMessage.from(payload.data())
    : RuntimeMessage.fromOwned(owned);
}

/**
 * Wraps received bytes for a serializer without copying them. Binding receive
 * Buffers keep their storage after the message closes and nothing writes to
 * them, so the payload may adopt them; the public from() and data() still copy.
 */
export function encodedPayloadFromOwned(bytes: Uint8Array): ZLinkEncodedPayload {
  return ZLinkEncodedPayload.fromOwned(bytes);
}

function rememberContentType(message: Message, contentType: string): Message {
  encodedContentTypes.set(message as object, contentType);
  return message;
}

export function validateJsonDecodeType(type?: Type): void {
  rejectProtobufDecode(frameworkProtobufMessageTypes.ofDeclaredType(type));
}
