import {
  allocateRecordBuffer,
  encodeRecordFromHead,
  encodeTransientRecordFromHead,
  extractRecordBuffer,
  RECORD_PREFIX_BYTES,
  RecordKind,
  validateRecordHeadEnd
} from '../foundation/record-envelope';
import { JSON_CONTENT_TYPE } from '../foundation/service-wire-constants';
export { JSON_CONTENT_TYPE } from '../foundation/service-wire-constants';
import { applicationMetadataInvalid } from '../foundation/service-metadata-codec';
import type { Message } from '../../contracts/Common/Message';
import type { ZLinkBackendMessageLike as MessageLike } from '../backend/runtime-values';
import { randomBytes } from 'node:crypto';
import * as protobuf from 'protobufjs/minimal';
import {
  type Type,
  ZLinkFrameworkErrorKind,
  ZLinkFrameworkException,
  type ZLinkMessageSerializer,
  type ZLinkFlowOrigin
} from '../../contracts';
import { borrowEncodedPayload } from '../../contracts/Common/encoded-payload-storage';
import {
  isZLinkMessage,
  materializeZLinkMessageValue,
  readZLinkMessageDeclaredType
} from '../../contracts/Common/ZLinkMessage';
import { ZLinkConfigurationException } from '../configuration';
import { remoteErrorMessage } from '../remote-error';
import {
  ZLinkFrameworkInternalErrorKind,
  createInternalFrameworkException
} from '../framework-errors-internal';
import { resolveFrameworkPacketName } from '../messaging/packet-name';
import {
  decodeFrameworkPayloadMessage,
  CHANNEL_JSON_PARSE_OPTIONS,
  unsupportedChannelContentType,
  encodedPayloadFromOwned,
  selectSerializerWithContentType,
  validateJsonDecodeType
} from '../messaging/payload-codec';
import { isCanonicalCodecContentType } from '../../contracts/Configuration/CodecContentType';
import {
  encodeFrameworkJsonV1Utf8,
  parseFrameworkJsonV1,
  withBorrowedFrameworkJsonV1Utf8
} from '../messaging/framework-json-v1';
import { markPayloadEncodeFailure } from '../diagnostics/encode-failure';
import { currentOrCreateFlow } from '../diagnostics/flow-context';
import { encodeChannelMultipartApplicationPayload } from '../foundation/service-wire-m6a-codec';
import { BOUNDS } from '../protocol/generated/service_wire_validator.generated';
import { zlink as ChannelHeaderProto } from './generated/channel-header-v1';
import { formatDeadlineText } from './channel-deadline-text';
import { ChannelHeaderPrefixes } from './channel-header-prefix';
import { codecsForFrameworkPacket } from './channel-framework-packets';
import {
  admissionQueueReplyName,
  isAdmissionQueuePacket
} from '../streams/admission-queue-messages';
import { readZLinkPacketJsonContract } from '../../contracts/Handlers/Attributes';
import type {
  ZLinkJsonSchema,
  ZLinkPacketJsonContract
} from '../../contracts/Handlers/JsonContract';
import {
  resolveMessageTypeForDecode,
  type ZLinkHandlerMessageType
} from '../../contracts/Common/HandlerMessageType';

type ChannelRecordTarget = boolean | 'record';

interface ChannelHeaderWriter {
  readonly buf: Uint8Array;
  readonly pos: number;
  finish(): Uint8Array;
  reset(): void;
  raw(value: Uint8Array): unknown;
}

const CHANNEL_HEADER_CODEC = (
  ChannelHeaderProto as unknown as {
    framework: {
      channel: {
        v1: {
          ChannelHeader: {
            create(): Record<string, unknown>;
            encode(
              value: unknown,
              writer?: ChannelHeaderWriter
            ): ChannelHeaderWriter & { len: number };
            decode(
              value: unknown,
              length?: number,
              end?: number,
              depth?: number,
              target?: unknown
            ): unknown;
          };
        };
      };
    };
  }
).framework.channel.v1.ChannelHeader;
// These codec calls are synchronous and run no application code, so one process-local scratch
// set can be reused safely.
const CHANNEL_HEADER_WRITER = CHANNEL_HEADER_CODEC.encode({});
const CHANNEL_HEADER_READER = protobuf.Reader.create(Buffer.alloc(0));
const CHANNEL_HEADER_TARGET = CHANNEL_HEADER_CODEC.create();
// The four leading header fields repeat across messages; their bytes still come
// from the generated encoder, see channel-header-prefix.ts.
const CHANNEL_HEADER_PREFIXES = new ChannelHeaderPrefixes(
  (kind, channelName, messageName, contentType) =>
    Buffer.from(
      CHANNEL_HEADER_CODEC.encode({ kind, channelName, messageName, contentType }).finish()
    )
);
const EMPTY_PROTOBUF_METADATA: readonly Readonly<{ key: string; value: string }>[] = Object.freeze(
  []
);

//  Shared default for the dominant no-metadata message; avoids a Map
//  allocation per outbound envelope.
const EMPTY_OUTBOUND_METADATA: ReadonlyMap<string, string> = new Map();

export const BINARY_CONTENT_TYPE = 'application/octet-stream';

export const enum ZLinkChannelMessageKind {
  Request = 1,
  Response = 2,
  Command = 3,
  Publish = 4,
  Error = 5
}

export interface ZLinkChannelEnvelopeHeader {
  readonly kind: ZLinkChannelMessageKind;
  readonly channelName: string;
  readonly messageName: string;
  readonly contentType: string;
  readonly correlationId: string | null;
  readonly deadline: string | null;
  readonly topic: string | null;
  readonly errorCode?: string | null;
  readonly errorMessage?: string | null;
  readonly source?: string | null;
  readonly metadata: Readonly<Record<string, string>>;
  readonly flowId?: string;
  readonly flowOrigin?: ZLinkFlowOrigin;
}

export interface ZLinkChannelEnvelope {
  readonly packetName?: string;
  readonly payload: Buffer;
  readonly header: ZLinkChannelEnvelopeHeader;
}

class ChannelRecordEnvelope implements ZLinkChannelEnvelope {
  readonly packetName: string;
  private cachedPayload: Buffer | undefined;

  constructor(
    readonly header: ZLinkChannelEnvelopeHeader,
    readonly recordBytes: Buffer,
    readonly payloadOffset: number
  ) {
    this.packetName = header.messageName;
  }

  get payload(): Buffer {
    return (this.cachedPayload ??= this.recordBytes.subarray(this.payloadOffset));
  }
}

export interface ZLinkChannelEnvelopeCodecRegistry {
  readonly serializers: ReadonlyMap<string, ZLinkMessageSerializer>;
}

const CHANNEL_CORRELATION_TEXT_LENGTH = 32;
const PREPARED_CHANNEL_CORRELATION = '0'.repeat(CHANNEL_CORRELATION_TEXT_LENGTH);
const CHANNEL_FLOW_TEXT = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

// A per-process random 64-bit prefix followed by a per-process counter, both
// as lowercase hex: unique among the runtime's pending requests (spec 06-obs/04
// §3) without drawing random bytes for every request — the shape Java
// ZLinkServiceOperationIds uses.
const CHANNEL_CORRELATION_PREFIX = randomBytes(CHANNEL_CORRELATION_TEXT_LENGTH / 4).toString('hex');
let channelCorrelationCounter = 0;

export function newChannelCorrelationId(): string {
  channelCorrelationCounter += 1;
  const suffix = channelCorrelationCounter.toString(16);
  return (
    CHANNEL_CORRELATION_PREFIX +
    PREPARED_CHANNEL_CORRELATION.slice(suffix.length, CHANNEL_CORRELATION_TEXT_LENGTH / 2) +
    suffix
  );
}

export function encodeChannelEnvelopeParts(
  kind: ZLinkChannelMessageKind,
  channelName: string,
  packetName: string | undefined,
  payload: unknown,
  timeoutMs?: number,
  topic?: string,
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  correlationId?: string,
  createFlow = true,
  metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA,
  forService: ChannelRecordTarget = false
): readonly MessageLike[] {
  return encodeChannelEnvelopePartsAtDeadline(
    kind,
    channelName,
    packetName,
    payload,
    timeoutMs === undefined ? undefined : Date.now() + timeoutMs,
    topic,
    codecs,
    correlationId,
    createFlow,
    metadata,
    forService
  );
}

/**
 * Internal hot-path encoder for client-server channel send/request records.
 * Returns a transient process-local scratch view (when within the scratch cap)
 * valid only until the next transient record encode; callers must hand it to a
 * synchronous consumer (such as native binding submit) immediately and never
 * retain or queue the returned Buffer.
 */
export function encodeChannelRecordBufferAtDeadline(
  kind: ZLinkChannelMessageKind,
  channelName: string,
  packetName: string | undefined,
  payload: unknown,
  deadlineUnixMs: number | undefined,
  topic: string | undefined,
  codecs: ZLinkChannelEnvelopeCodecRegistry | undefined,
  correlationId: string | undefined,
  createFlow: boolean,
  metadata: ReadonlyMap<string, string>
): Buffer {
  if (
    deadlineUnixMs !== undefined &&
    (!Number.isSafeInteger(deadlineUnixMs) || deadlineUnixMs <= 0)
  ) {
    throw new RangeError('deadlineUnixMs must be a positive safe integer.');
  }
  const messageName = resolveFrameworkPacketName(payload, packetName, 'Channel');
  return encodePayload(
    payload,
    codecsForFrameworkPacket(messageName, codecs),
    messageName,
    'payload',
    kind,
    channelName,
    correlationId,
    deadlineUnixMs,
    topic,
    createFlow,
    metadata,
    'record-buffer'
  );
}

/**
 * Encodes an outbound channel envelope with a deadline that was established
 * before synchronous payload encoding began. This is an internal runtime
 * entry point for operations that must not extend their original deadline
 * while the message is being serialized.
 */
export function encodeChannelEnvelopePartsAtDeadline(
  kind: ZLinkChannelMessageKind,
  channelName: string,
  packetName: string | undefined,
  payload: unknown,
  deadlineUnixMs: number | undefined,
  topic?: string,
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  correlationId?: string,
  createFlow = true,
  metadata: ReadonlyMap<string, string> = EMPTY_OUTBOUND_METADATA,
  forService: ChannelRecordTarget = false
): readonly MessageLike[] {
  if (
    deadlineUnixMs !== undefined &&
    (!Number.isSafeInteger(deadlineUnixMs) || deadlineUnixMs <= 0)
  ) {
    throw new RangeError('deadlineUnixMs must be a positive safe integer.');
  }
  const messageName = resolveFrameworkPacketName(payload, packetName, 'Channel');
  return encodePayload(
    payload,
    codecsForFrameworkPacket(messageName, codecs),
    messageName,
    'payload',
    kind,
    channelName,
    correlationId,
    deadlineUnixMs,
    topic,
    createFlow,
    metadata,
    forService
  );
}

export function encodeChannelPublishEnvelopeParts(
  channelName: string,
  topic: string,
  packetName: string | undefined,
  payload: unknown,
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  createFlow = true
): readonly MessageLike[] {
  const messageName = resolveFrameworkPacketName(payload, packetName, 'Channel');
  return encodePayload(
    payload,
    codecsForFrameworkPacket(messageName, codecs),
    messageName,
    'payload',
    ZLinkChannelMessageKind.Publish,
    channelName,
    undefined,
    undefined,
    topic,
    createFlow,
    EMPTY_OUTBOUND_METADATA
  );
}

export function encodeChannelReplyParts(
  request: ZLinkChannelEnvelopeHeader,
  payload: unknown,
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  forService: ChannelRecordTarget = false
): readonly MessageLike[] {
  const replyName = admissionQueueReplyName(request.messageName) ?? request.messageName;
  return encodePayload(
    payload ?? Buffer.alloc(0),
    codecsForFrameworkPacket(replyName, codecs),
    replyName,
    'reply',
    ZLinkChannelMessageKind.Response,
    request.channelName,
    request.correlationId ?? undefined,
    undefined,
    undefined,
    false,
    EMPTY_OUTBOUND_METADATA,
    forService,
    request
  );
}

/**
 * Reply metadata marker for errors the framework generated itself (never for
 * application handler failures). Lets a requester distinguish a
 * framework-origin NOT_FOUND (e.g. stale route / missing handler) from an
 * application error that happens to use the same kind.
 */
export const ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY = 'zlink.origin';
export const ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE = 'framework';
export const FRAMEWORK_ERROR_REPLY_METADATA: Readonly<Record<string, string>> = Object.freeze({
  [ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY]: ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE
});

/**
 * Cross-language errorCode wire names, indexed by ZLinkFrameworkErrorKind.
 * Canonical table: C++ channel_reply_writer.cpp error_code_name(). Every
 * language encodes the snake_case name on the wire; numeric codes are a
 * process-local representation and never cross the wire.
 */
const ERROR_KIND_WIRE_NAMES: readonly string[] = [
  'not_found', // 0
  'already_exists', // 1
  'type_mismatch', // 2
  'not_configured', // 3
  'rejected', // 4
  'unavailable', // 5
  'deadline_exceeded', // 6
  'shutting_down', // 7
  'protocol_error', // 8
  'invalid_operation', // 9
  'data_lost', // 10
  'internal_failure' // 11
];

const ERROR_KIND_BY_WIRE_NAME: ReadonlyMap<string, ZLinkFrameworkErrorKind> = new Map(
  ERROR_KIND_WIRE_NAMES.map((name, kind) => [name, kind as ZLinkFrameworkErrorKind])
);

export function channelErrorKindFromCode(code: string): ZLinkFrameworkErrorKind | undefined {
  return ERROR_KIND_BY_WIRE_NAME.get(code);
}

export function channelErrorCodeName(kind: ZLinkFrameworkErrorKind): string {
  return ERROR_KIND_WIRE_NAMES[kind] ?? 'internal_failure';
}

/**
 * A channel error decoded from an Error reply envelope. `origin` carries the
 * header metadata `zlink.origin` value when the peer marked the error (for
 * example 'framework' for framework-generated stale-route errors). It is
 * exposed for consumers only; the transport-level stale-route decision does
 * not read it.
 */
export interface ZLinkChannelDecodedError extends Error {
  origin?: string;
}

export function encodeChannelErrorReplyParts(
  request: ZLinkChannelEnvelopeHeader,
  error: unknown,
  metadata: Readonly<Record<string, string>> = EMPTY_APPLICATION_METADATA,
  forService: ChannelRecordTarget = false
): readonly MessageLike[] {
  const errorCode = channelErrorCodeName(
    error instanceof ZLinkFrameworkException ? error.kind : ZLinkFrameworkErrorKind.InternalFailure
  );
  const errorMessage = remoteErrorMessage(
    error,
    metadata[ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY] === ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE
  );
  return writeChannelParts(
    ZLinkChannelMessageKind.Error,
    request.channelName,
    request.messageName,
    JSON_CONTENT_TYPE,
    request.correlationId,
    null,
    null,
    errorCode,
    errorMessage,
    undefined,
    metadata,
    request.flowId,
    request.flowOrigin,
    encodeFrameworkJsonV1Utf8(null),
    forService
  );
}

export function decodeChannelReply<TReply>(
  parts: readonly Message[],
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  replyType?: Type<unknown>,
  requestName?: string,
  record = false
): TReply {
  let recordBytes: Buffer | undefined;
  let headEnd = 0;
  let header: ZLinkChannelEnvelopeHeader;
  if (record) {
    recordBytes = extractRecordBuffer(parts);
    headEnd = validateRecordHeadEnd(recordBytes, RecordKind.Channel);
    header = decodeChannelHead(recordBytes, true, RECORD_PREFIX_BYTES, headEnd);
  } else {
    header = decodeChannelHeader(parts);
  }
  if (header.kind === ZLinkChannelMessageKind.Error) {
    throw decodeChannelError(header);
  }
  if (header.kind !== ZLinkChannelMessageKind.Response) {
    throw new ZLinkConfigurationException(`Channel reply kind '${header.kind}' is not a response.`);
  }
  const expectedReplyName = admissionQueueReplyName(requestName);
  if (expectedReplyName !== undefined && header.messageName !== expectedReplyName) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ProtocolError,
      `Expected admission queue reply '${expectedReplyName}', received '${header.messageName}'.`
    );
  }
  requireAdmissionQueueJson(header);
  return decodeFrameworkPayloadMessage(
    recordBytes ?? parts[1]?.data(),
    codecs,
    replyType as Type<TReply> | undefined,
    header.contentType,
    header.messageName,
    'reply',
    'channel',
    recordBytes === undefined ? 0 : headEnd
  );
}

function decodeChannelError(header: ZLinkChannelEnvelopeHeader): ZLinkChannelDecodedError {
  const code = header.errorCode;
  let failure: ZLinkChannelDecodedError;
  if (code === undefined || code === null || code.trim().length === 0) {
    failure = new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ProtocolError,
      'Channel Error reply does not contain a non-empty errorCode.'
    );
  } else {
    const message = header.errorMessage ?? 'ZLink channel request failed.';
    //  Cross-language contract: errorCode carries the snake_case wire name.
    //  An unknown name degrades to InternalFailure, matching the C++
    //  request_failure_mapper fallback for unrecognized codes.
    const publicKind = channelErrorKindFromCode(code) ?? ZLinkFrameworkErrorKind.InternalFailure;
    failure = new ZLinkFrameworkException(publicKind, message);
  }
  //  Cross-language contract (.NET ZLinkErrorOriginWire.RemoteReplyOrigin /
  //  ZLinkEnvelopeErrorMapper): every error DECODED FROM A REMOTE REPLY is
  //  classified, never left unmarked. The zlink.origin=framework marker
  //  means the framework itself produced the error (stale route, sealed
  //  admission, dispatch rejection); its absence means a remote application
  //  handler produced it. Local/transport failures that never round-trip a
  //  reply (this function's only caller, decodeChannelReply, is only
  //  reached for bytes that DID come back over the wire) are unaffected and
  //  stay unclassified (`origin: undefined`, i.e. "unspecified") because
  //  they never call this function at all.
  failure.origin =
    header.metadata[ZLINK_FRAMEWORK_ORIGIN_METADATA_KEY] === ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE
      ? ZLINK_FRAMEWORK_ORIGIN_METADATA_VALUE
      : 'application';
  return failure;
}

export function decodeChannelEnvelope(
  parts: readonly Message[],
  decodedHeader?: ZLinkChannelEnvelopeHeader,
  flowEnabled = true,
  record = false,
  rawPayload?: Buffer
): ZLinkChannelEnvelope {
  const recordBytes = rawPayload ?? (record ? extractRecordBuffer(parts) : undefined);
  const headEnd =
    recordBytes !== undefined ? validateRecordHeadEnd(recordBytes, RecordKind.Channel) : 0;
  let header =
    decodedHeader ??
    (recordBytes === undefined
      ? decodeChannelHeader(parts, flowEnabled)
      : decodeChannelHead(recordBytes, flowEnabled, RECORD_PREFIX_BYTES, headEnd));
  if (!flowEnabled && (header.flowId !== undefined || header.flowOrigin !== undefined)) {
    // Spec 27 §4: with tracing Off the processing point neither reads the
    // inbound flow fields into context nor copies them into the reply or any
    // forwarded message. Dropping them here keeps every downstream consumer
    // (dispatch fields, reply encoders, traces) naturally flow-free.
    header = { ...header, flowId: undefined, flowOrigin: undefined };
  }
  if (recordBytes !== undefined) {
    // The owning receive loop keeps the Message open until dispatch completes.
    return new ChannelRecordEnvelope(header, recordBytes, headEnd);
  }
  const payload = parts.at(1)?.data();
  if (payload === undefined) {
    throw new ZLinkConfigurationException('Channel envelope body part is missing.');
  }
  // The owning receive loop keeps the Message open until dispatch completes.
  return { header, packetName: header.messageName, payload };
}

export type ZLinkChannelPayloadDecoder = (envelope: ZLinkChannelEnvelope) => unknown;

export function prepareChannelPayloadDecoder(
  packetName: string,
  codecs: ZLinkChannelEnvelopeCodecRegistry | undefined,
  messageType: ZLinkHandlerMessageType | undefined
): ZLinkChannelPayloadDecoder {
  const contract = readZLinkPacketJsonContract(packetName);
  return (envelope) =>
    decodeChannelPayload(envelope, codecs, resolveMessageTypeForDecode(messageType), contract);
}

export function decodeChannelPayload(
  envelope: ZLinkChannelEnvelope,
  codecs?: ZLinkChannelEnvelopeCodecRegistry,
  messageType?: Type,
  contract?: ZLinkPacketJsonContract
): unknown {
  try {
    const { header } = envelope;
    const { contentType } = header;
    if (
      contentType !== JSON_CONTENT_TYPE &&
      contentType !== BINARY_CONTENT_TYPE &&
      !isCanonicalCodecContentType(contentType)
    ) {
      throw unsupportedChannelContentType(contentType);
    }
    requireAdmissionQueueJson(header);
    const serializer = codecs?.serializers.get(contentType);
    if (serializer !== undefined) {
      return serializer.deserialize(
        encodedPayloadFromOwned(envelope.payload),
        (messageType ?? Object) as never
      );
    }
    if (contentType === BINARY_CONTENT_TYPE) {
      // The receive loop owns the Message for the duration of dispatch.
      return envelope.payload;
    }
    if (contentType === JSON_CONTENT_TYPE) {
      validateJsonDecodeType(messageType);
      const text =
        envelope instanceof ChannelRecordEnvelope
          ? envelope.recordBytes.toString('utf8', envelope.payloadOffset)
          : envelope.payload.toString();
      return materializeZLinkMessageValue(
        parseWireJson(text, schemaForInboundChannelEnvelope(header, contract)),
        messageType
      );
    }
    throw unsupportedChannelContentType(contentType);
  } catch (error) {
    if (error instanceof ZLinkFrameworkException) {
      throw error;
    }
    throw createInternalFrameworkException(
      ZLinkFrameworkInternalErrorKind.PayloadDecodeFailed,
      `PayloadDecodeFailed: failed to decode channel payload for '${envelope.header.channelName}:${envelope.header.messageName}'.`,
      error
    );
  }
}

function requireAdmissionQueueJson(header: ZLinkChannelEnvelopeHeader): void {
  if (header.contentType !== JSON_CONTENT_TYPE && isAdmissionQueuePacket(header.messageName)) {
    throw unsupportedChannelContentType(header.contentType);
  }
}

export function closeMessages(parts: readonly MessageLike[]): void {
  for (const part of parts) {
    if (typeof (part as { close?: unknown }).close === 'function') {
      (part as Message).close();
    }
  }
}

function encodePayload(
  value: unknown,
  codecs: ZLinkChannelEnvelopeCodecRegistry | undefined,
  packetName: string,
  contractPart: 'payload' | 'reply',
  kind: ZLinkChannelMessageKind,
  channelName: string,
  correlationId: string | undefined,
  deadlineUnixMs: number | undefined,
  topic: string | undefined,
  createFlow: boolean,
  metadata: ReadonlyMap<string, string>,
  forService: 'record-buffer',
  request?: ZLinkChannelEnvelopeHeader
): Buffer;
function encodePayload(
  value: unknown,
  codecs: ZLinkChannelEnvelopeCodecRegistry | undefined,
  packetName: string,
  contractPart: 'payload' | 'reply',
  kind: ZLinkChannelMessageKind,
  channelName: string,
  correlationId: string | undefined,
  deadlineUnixMs: number | undefined,
  topic: string | undefined,
  createFlow: boolean,
  metadata: ReadonlyMap<string, string>,
  forService?: ChannelRecordTarget,
  request?: ZLinkChannelEnvelopeHeader
): readonly MessageLike[];
function encodePayload(
  value: unknown,
  codecs: ZLinkChannelEnvelopeCodecRegistry | undefined,
  packetName: string,
  contractPart: 'payload' | 'reply',
  kind: ZLinkChannelMessageKind,
  channelName: string,
  correlationId: string | undefined,
  deadlineUnixMs: number | undefined,
  topic: string | undefined,
  createFlow: boolean,
  metadata: ReadonlyMap<string, string>,
  forService: ChannelRecordTarget | 'record-buffer' = false,
  request?: ZLinkChannelEnvelopeHeader
): Buffer | readonly MessageLike[] {
  let declaredType;
  let contentType: string;
  let message: MessageLike;
  const isRecord = forService === 'record' || forService === 'record-buffer';
  let jsonSchema: ZLinkJsonSchema | undefined;
  let useBorrowedJson = false;
  try {
    if (isZLinkMessage(value) && value.isEncoded()) {
      const payload = value.toEncodedPayload();
      contentType = BINARY_CONTENT_TYPE;
      message = borrowEncodedPayload(payload) ?? payload.data();
    } else {
      if (isZLinkMessage(value)) {
        declaredType = readZLinkMessageDeclaredType(value);
        value = value.decode();
      }
      const selected = selectSerializerWithContentType(value, codecs, declaredType);
      if (
        selected !== undefined &&
        !(Buffer.isBuffer(value) || value instanceof Uint8Array || isMessage(value))
      ) {
        const payload = selected.serializer.serialize(value);
        contentType = selected.contentType;
        message = borrowEncodedPayload(payload) ?? payload.data();
      } else if (Buffer.isBuffer(value) || value instanceof Uint8Array || isMessage(value)) {
        contentType = BINARY_CONTENT_TYPE;
        message = value;
      } else {
        contentType = JSON_CONTENT_TYPE;
        jsonSchema = readZLinkPacketJsonContract(packetName)?.[contractPart];
        if (isRecord) {
          useBorrowedJson = true;
          message = EMPTY_BUFFER;
        } else {
          message = encodeFrameworkJsonV1Utf8(value, jsonSchema);
        }
      }
    }
  } catch (error) {
    throw markPayloadEncodeFailure(error);
  }
  if (useBorrowedJson) {
    return writeBorrowedJsonChannelOutput(
      kind,
      channelName,
      packetName,
      contentType,
      request,
      correlationId,
      deadlineUnixMs,
      topic,
      contractPart,
      metadata,
      createFlow,
      value,
      jsonSchema,
      forService
    );
  }
  const flow = request ?? (createFlow ? currentOrCreateFlow('Application') : undefined);
  return writeChannelOutput(
    kind,
    channelName,
    packetName,
    contentType,
    request === undefined
      ? correlationIdForOutboundKind(kind, correlationId)
      : request.correlationId,
    deadlineUnixMs === undefined ? null : formatDeadlineText(deadlineUnixMs),
    topic ?? null,
    contractPart === 'reply' ? undefined : null,
    contractPart === 'reply' ? undefined : null,
    undefined,
    applicationMetadataRecord(metadata),
    flow?.flowId,
    flow?.flowOrigin,
    message,
    forService
  );
}

function isMessage(value: unknown): value is Message {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { data?: unknown }).data === 'function'
  );
}

const EMPTY_BUFFER = Buffer.alloc(0);
const NO_OUTPUT_ERROR = Symbol('no-output-error');

function writeBorrowedJsonChannelOutput(
  kind: ZLinkChannelMessageKind,
  channelName: string,
  packetName: string,
  contentType: string,
  request: ZLinkChannelEnvelopeHeader | undefined,
  correlationId: string | undefined,
  deadlineUnixMs: number | undefined,
  topic: string | undefined,
  contractPart: 'payload' | 'reply',
  metadata: ReadonlyMap<string, string>,
  createFlow: boolean,
  value: unknown,
  jsonSchema: ZLinkJsonSchema | undefined,
  forService: ChannelRecordTarget | 'record-buffer'
): Buffer | readonly MessageLike[] {
  let outputError: unknown = NO_OUTPUT_ERROR;
  try {
    return withBorrowedFrameworkJsonV1Utf8(value, jsonSchema, (borrowedBytes) => {
      try {
        const flow = request ?? (createFlow ? currentOrCreateFlow('Application') : undefined);
        return writeChannelOutput(
          kind,
          channelName,
          packetName,
          contentType,
          request === undefined
            ? correlationIdForOutboundKind(kind, correlationId)
            : request.correlationId,
          deadlineUnixMs === undefined ? null : formatDeadlineText(deadlineUnixMs),
          topic ?? null,
          contractPart === 'reply' ? undefined : null,
          contractPart === 'reply' ? undefined : null,
          undefined,
          applicationMetadataRecord(metadata),
          flow?.flowId,
          flow?.flowOrigin,
          borrowedBytes,
          forService
        );
      } catch (err) {
        outputError = err;
        throw err;
      }
    });
  } catch (error) {
    if (Object.is(error, outputError)) {
      throw error;
    }
    throw markPayloadEncodeFailure(error);
  }
}

function writeChannelParts(
  kind: ZLinkChannelMessageKind,
  channelName: string,
  messageName: string,
  contentType: string,
  correlationId: string | null,
  deadline: string | null,
  topic: string | null,
  errorCode: string | null | undefined,
  errorMessage: string | null | undefined,
  source: string | null | undefined,
  metadata: Readonly<Record<string, string>>,
  flowId: string | undefined,
  flowOrigin: ZLinkFlowOrigin | undefined,
  payload: MessageLike,
  forService: ChannelRecordTarget
): readonly MessageLike[] {
  return writeChannelOutput(
    kind,
    channelName,
    messageName,
    contentType,
    correlationId,
    deadline,
    topic,
    errorCode,
    errorMessage,
    source,
    metadata,
    flowId,
    flowOrigin,
    payload,
    forService
  );
}

function writeChannelOutput(
  kind: ZLinkChannelMessageKind,
  channelName: string,
  messageName: string,
  contentType: string,
  correlationId: string | null,
  deadline: string | null,
  topic: string | null,
  errorCode: string | null | undefined,
  errorMessage: string | null | undefined,
  source: string | null | undefined,
  metadata: Readonly<Record<string, string>>,
  flowId: string | undefined,
  flowOrigin: ZLinkFlowOrigin | undefined,
  payload: MessageLike,
  forService: 'record-buffer'
): Buffer;
function writeChannelOutput(
  kind: ZLinkChannelMessageKind,
  channelName: string,
  messageName: string,
  contentType: string,
  correlationId: string | null,
  deadline: string | null,
  topic: string | null,
  errorCode: string | null | undefined,
  errorMessage: string | null | undefined,
  source: string | null | undefined,
  metadata: Readonly<Record<string, string>>,
  flowId: string | undefined,
  flowOrigin: ZLinkFlowOrigin | undefined,
  payload: MessageLike,
  forService: ChannelRecordTarget
): readonly MessageLike[];
function writeChannelOutput(
  kind: ZLinkChannelMessageKind,
  channelName: string,
  messageName: string,
  contentType: string,
  correlationId: string | null,
  deadline: string | null,
  topic: string | null,
  errorCode: string | null | undefined,
  errorMessage: string | null | undefined,
  source: string | null | undefined,
  metadata: Readonly<Record<string, string>>,
  flowId: string | undefined,
  flowOrigin: ZLinkFlowOrigin | undefined,
  payload: MessageLike,
  forService: ChannelRecordTarget | 'record-buffer'
): Buffer | readonly MessageLike[];
function writeChannelOutput(
  kind: ZLinkChannelMessageKind,
  channelName: string,
  messageName: string,
  contentType: string,
  correlationId: string | null,
  deadline: string | null,
  topic: string | null,
  errorCode: string | null | undefined,
  errorMessage: string | null | undefined,
  source: string | null | undefined,
  metadata: Readonly<Record<string, string>>,
  flowId: string | undefined,
  flowOrigin: ZLinkFlowOrigin | undefined,
  payload: MessageLike,
  forService: ChannelRecordTarget | 'record-buffer'
): Buffer | readonly MessageLike[] {
  const sortedMetadata =
    metadata === EMPTY_APPLICATION_METADATA
      ? EMPTY_PROTOBUF_METADATA
      : Object.keys(metadata)
          .sort((left, right) => Buffer.compare(Buffer.from(left), Buffer.from(right)))
          .map((key) => ({ key, value: metadata[key]! }));
  const prefix = CHANNEL_HEADER_PREFIXES.forFields(kind, channelName, messageName, contentType);
  // OUTBOUND_CHANNEL_HEADER keeps kind, channelName, messageName and contentType at their
  // proto3 defaults, so the encoder skips them; the prefix bytes stand in for them.
  const payloadView = forService === true && !isMessage(payload) ? payload : undefined;
  if (sortedMetadata.length !== 0) {
    if (applicationMetadataInvalid(sortedMetadata)) {
      throw new ZLinkConfigurationException(
        `Channel application metadata exceeds the ${BOUNDS.metadataBytes}-byte limit.`
      );
    }
  }
  const isRecord = forService === 'record' || forService === 'record-buffer';
  // data() is application code that can send again, so it runs before the shared header and
  // writer are used.
  const recordPayload = isRecord ? (isMessage(payload) ? payload.data() : payload) : undefined;
  if (
    isRecord &&
    sortedMetadata.length === 0 &&
    errorCode == null &&
    errorMessage == null &&
    source == null &&
    topic === null &&
    recordPayload instanceof Uint8Array &&
    (correlationId === null || (correlationId.length > 0 && correlationId.length < 128)) &&
    (deadline === null || (deadline.length > 0 && deadline.length < 128)) &&
    (flowId === undefined || (flowId.length > 0 && flowId.length < 128 && isAsciiString(flowId)))
  ) {
    const prefixBytes = prefix.bytes;
    const headLength =
      prefixBytes.length +
      (correlationId !== null ? 2 + correlationId.length : 0) +
      (deadline !== null ? 2 + deadline.length : 0) +
      (flowId !== undefined ? 2 + flowId.length : 0) +
      (flowOrigin !== undefined ? 2 : 0);
    const out = allocateRecordBuffer(
      RECORD_PREFIX_BYTES + headLength + recordPayload.byteLength,
      forService === 'record-buffer'
    );
    out[0] = RecordKind.Channel;
    out.writeUInt32BE(headLength, 1);
    let pos = RECORD_PREFIX_BYTES;
    prefixBytes.copy(out, pos);
    pos += prefixBytes.length;
    if (correlationId !== null) pos = writeAsciiProtoField(out, pos, 42, correlationId);
    if (deadline !== null) pos = writeAsciiProtoField(out, pos, 50, deadline);
    if (flowId !== undefined) pos = writeAsciiProtoField(out, pos, 74, flowId);
    if (flowOrigin !== undefined) {
      out[pos++] = 80;
      out[pos++] = encodeFlowOrigin(flowOrigin);
    }
    if (Buffer.isBuffer(recordPayload)) recordPayload.copy(out, pos);
    else out.set(recordPayload, pos);
    return forService === 'record-buffer' ? out : ([out] as readonly MessageLike[]);
  }
  const header = OUTBOUND_CHANNEL_HEADER;
  header.correlationId = correlationId;
  header.deadline = deadline;
  header.errorCode = errorCode ?? null;
  header.errorMessage = errorMessage ?? null;
  header.flowId = flowId ?? null;
  header.flowOrigin = flowOrigin === undefined ? null : encodeFlowOrigin(flowOrigin);
  header.source = source ?? null;
  header.topic = topic;
  header.metadata = sortedMetadata;
  try {
    CHANNEL_HEADER_WRITER.raw(prefix.bytes);
    const writer = CHANNEL_HEADER_CODEC.encode(header, CHANNEL_HEADER_WRITER);
    if (payloadView !== undefined) {
      return encodeChannelMultipartApplicationPayload(writer.buf, writer.pos, payloadView);
    }
    if (forService === 'record-buffer') {
      return encodeTransientRecordFromHead(
        RecordKind.Channel,
        writer.buf,
        writer.pos,
        recordPayload
      );
    }
    if (isRecord) {
      return [
        encodeRecordFromHead(RecordKind.Channel, writer.buf, writer.pos, recordPayload)
      ] as readonly MessageLike[];
    }
    const bytes = writer.finish();
    return [Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes), payload];
  } finally {
    CHANNEL_HEADER_WRITER.reset();
  }
}

const OUTBOUND_CHANNEL_HEADER: Record<string, unknown> = {
  kind: 0,
  channelName: '',
  messageName: '',
  contentType: '',
  correlationId: null,
  deadline: null,
  errorCode: null,
  errorMessage: null,
  flowId: null,
  flowOrigin: null,
  source: null,
  topic: null,
  metadata: EMPTY_PROTOBUF_METADATA
};

function encodeFlowOrigin(origin: ZLinkFlowOrigin): number {
  switch (origin) {
    case 'Inbound':
      return 1;
    case 'Timer':
      return 2;
    case 'Application':
      return 3;
    case 'Lifecycle':
      return 4;
  }
}

/** Parses the sole channel header wire format; semantic checks follow in Framework validation. */
export function decodeChannelHeaderRecord(payload: Buffer): Record<string, unknown> {
  const decoded = decodeChannelHeaderRecordIntoScratch(payload);
  return {
    ...decoded,
    metadata: Array.isArray(decoded.metadata) ? decoded.metadata.slice() : decoded.metadata
  };
}

function decodeChannelHeaderRecordIntoScratch(
  payload: Buffer,
  offset = 0,
  end = payload.length
): Record<string, unknown> {
  try {
    const target = CHANNEL_HEADER_TARGET;
    // A header that starts with a known prefix already has its first four fields decoded.
    const known = CHANNEL_HEADER_PREFIXES.matching(payload, offset, end);
    target.kind = known === undefined ? 0 : known.kind;
    target.channelName = known === undefined ? '' : known.channelName;
    target.messageName = known === undefined ? '' : known.messageName;
    target.contentType = known === undefined ? '' : known.contentType;
    target.correlationId = null;
    target.deadline = null;
    target.errorCode = null;
    target.errorMessage = null;
    target.flowId = null;
    target.flowOrigin = null;
    target.source = null;
    target.topic = null;
    target.$unknowns = undefined;
    const metadata = target.metadata;
    if (Array.isArray(metadata)) metadata.length = 0;
    CHANNEL_HEADER_READER.buf = payload;
    CHANNEL_HEADER_READER.pos = known === undefined ? offset : offset + known.bytes.length;
    CHANNEL_HEADER_READER.len = end;
    const decoded = CHANNEL_HEADER_CODEC.decode(
      CHANNEL_HEADER_READER,
      undefined,
      undefined,
      undefined,
      target
    ) as Record<string, unknown>;
    if (known === undefined) {
      CHANNEL_HEADER_PREFIXES.learn(
        payload,
        decoded.kind,
        decoded.channelName,
        decoded.messageName,
        decoded.contentType,
        offset,
        end
      );
    }
    return decoded;
  } catch (error) {
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ProtocolError,
      'Channel envelope header protobuf is malformed.',
      { cause: error }
    );
  }
}

function parseWireJson(payload: string, schema?: ZLinkJsonSchema): unknown {
  return parseFrameworkJsonV1(payload, CHANNEL_JSON_PARSE_OPTIONS, schema);
}

export function decodeChannelHeader(
  parts: readonly Message[],
  flowEnabled = true,
  record = false
): ZLinkChannelEnvelopeHeader {
  if (record) {
    const recordBytes = extractRecordBuffer(parts);
    const headEnd = validateRecordHeadEnd(recordBytes, RecordKind.Channel);
    return decodeChannelHead(recordBytes, flowEnabled, RECORD_PREFIX_BYTES, headEnd);
  }
  if (parts.length === 0) {
    throw new ZLinkConfigurationException('Channel envelope header part is missing.');
  }
  return decodeChannelHead(parts[0].data(), flowEnabled);
}

function decodeChannelHead(
  head: Buffer,
  flowEnabled: boolean,
  offset = 0,
  end = head.length
): ZLinkChannelEnvelopeHeader {
  const decoded = decodeChannelHeaderRecordIntoScratch(head, offset, end);
  try {
    return validateChannelHeader(decoded, flowEnabled);
  } catch (error) {
    if (
      error instanceof ZLinkFrameworkException &&
      error.kind === ZLinkFrameworkErrorKind.ProtocolError
    ) {
      throw error;
    }
    throw new ZLinkFrameworkException(
      ZLinkFrameworkErrorKind.ProtocolError,
      error instanceof Error ? error.message : 'Channel envelope header contains invalid values.',
      error
    );
  }
}

function schemaForInboundChannelEnvelope(
  header: ZLinkChannelEnvelopeHeader,
  contract = readZLinkPacketJsonContract(header.messageName)
): ZLinkJsonSchema | undefined {
  return header.kind === ZLinkChannelMessageKind.Response ? contract?.reply : contract?.payload;
}

function validateChannelHeader(value: unknown, flowEnabled = true): ZLinkChannelEnvelopeHeader {
  if (!isRecord(value)) {
    throw new ZLinkConfigurationException('Channel envelope header must be a protobuf message.');
  }
  const raw = value as Record<string, unknown>;
  const kind = requireChannelMessageKind(raw.kind);
  const contentType = requireDecodedString(raw.contentType, 'contentType');
  const flowId = flowEnabled ? optionalFlowId(raw.flowId) : undefined;
  const flowOrigin = flowEnabled ? optionalFlowOrigin(raw.flowOrigin) : undefined;
  if ((flowId === undefined) !== (flowOrigin === undefined)) {
    throw new ZLinkConfigurationException(
      'Channel envelope flowId and flowOrigin must both be present or absent.'
    );
  }
  const correlationId =
    raw.correlationId === undefined
      ? null
      : requireDecodedNullableString(raw.correlationId, 'correlationId');
  if (correlationId !== null) validateCorrelationValue(correlationId);
  const channelName = requireDecodedString(raw.channelName, 'channelName');
  const messageName = requireDecodedString(raw.messageName, 'messageName');
  const deadline =
    raw.deadline === undefined ? null : requireDecodedNullableString(raw.deadline, 'deadline');
  const topic = raw.topic === undefined ? null : requireDecodedNullableString(raw.topic, 'topic');
  const errorCode =
    raw.errorCode === undefined ? null : requireDecodedNullableString(raw.errorCode, 'errorCode');
  const errorMessage =
    raw.errorMessage === undefined
      ? null
      : requireDecodedNullableString(raw.errorMessage, 'errorMessage');
  const source = raw.source == null ? undefined : requireDecodedString(raw.source, 'source');
  const metadataEntries = raw.metadata;
  if (!Array.isArray(metadataEntries)) {
    throw new ZLinkConfigurationException('Channel application metadata must be repeated entries.');
  }
  let checkedMetadata: Readonly<Record<string, string>>;
  if (metadataEntries.length === 0) {
    checkedMetadata = EMPTY_APPLICATION_METADATA;
  } else {
    const metadata: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    for (const entry of metadataEntries) {
      if (!isRecord(entry))
        throw new ZLinkConfigurationException('Channel metadata entry is invalid.');
      const key = requireDecodedString(entry.key, 'metadata.key');
      const entryValue = requireDecodedString(entry.value, `metadata.${key}`);
      if (key.length === 0) {
        throw new ZLinkConfigurationException(
          'Channel application metadata key must not be empty.'
        );
      }
      if (Object.prototype.hasOwnProperty.call(metadata, key)) {
        throw new ZLinkConfigurationException(
          'Channel application metadata contains a duplicate key.'
        );
      }
      metadata[key] = entryValue;
    }
    checkedMetadata = Object.freeze(metadata as Record<string, string>);
    if (applicationMetadataInvalid(metadataEntries as { key: string; value: string }[])) {
      throw new ZLinkConfigurationException(
        `Channel application metadata exceeds the ${BOUNDS.metadataBytes}-byte limit.`
      );
    }
  }
  return {
    kind,
    channelName,
    messageName,
    contentType,
    correlationId,
    deadline,
    topic,
    errorCode,
    errorMessage,
    source,
    metadata: checkedMetadata,
    flowId,
    flowOrigin
  };
}

function correlationIdForOutboundKind(
  kind: ZLinkChannelMessageKind,
  correlationId: string | null | undefined
): string | null {
  if (kind === ZLinkChannelMessageKind.Request) {
    if (correlationId === undefined || correlationId === null) return newChannelCorrelationId();
    validateCorrelationValue(correlationId);
    return correlationId;
  }
  if (kind === ZLinkChannelMessageKind.Command || kind === ZLinkChannelMessageKind.Publish) {
    if (correlationId !== undefined && correlationId !== null) {
      throw new ZLinkConfigurationException(
        `Channel ${kind === ZLinkChannelMessageKind.Publish ? 'publish' : 'send'} must not contain correlationId.`
      );
    }
    return null;
  }
  const selected = correlationId ?? null;
  validateCorrelationForKind(kind, selected);
  return selected;
}

function validateCorrelationForKind(
  kind: ZLinkChannelMessageKind,
  correlationId: string | null
): void {
  if (
    kind === ZLinkChannelMessageKind.Request ||
    kind === ZLinkChannelMessageKind.Response ||
    kind === ZLinkChannelMessageKind.Error
  ) {
    if (correlationId === null) {
      throw new ZLinkConfigurationException(
        `Channel ${channelKindName(kind)} requires correlationId.`
      );
    }
    validateCorrelationValue(correlationId);
    return;
  }
  if (correlationId !== null) {
    throw new ZLinkConfigurationException(
      `Channel ${channelKindName(kind)} must not contain correlationId.`
    );
  }
}

const MAXIMUM_CORRELATION_ID_BYTES = 64;

const NON_ASCII_CORRELATION_ID = /[^\x00-\x7f]/;

export function isValidChannelCorrelationId(value: string): boolean {
  return (
    value.length >= 1 &&
    value.length <= MAXIMUM_CORRELATION_ID_BYTES &&
    !value.includes('\0') &&
    !NON_ASCII_CORRELATION_ID.test(value)
  );
}

function validateCorrelationValue(correlationId: string): void {
  if (!isValidChannelCorrelationId(correlationId)) {
    throw new ZLinkConfigurationException(
      'Channel envelope correlationId must be a non-empty ASCII value of at most 64 bytes.'
    );
  }
}

function channelKindName(kind: ZLinkChannelMessageKind): string {
  switch (kind) {
    case ZLinkChannelMessageKind.Request:
      return 'request';
    case ZLinkChannelMessageKind.Response:
      return 'response';
    case ZLinkChannelMessageKind.Command:
      return 'send';
    case ZLinkChannelMessageKind.Publish:
      return 'publish';
    case ZLinkChannelMessageKind.Error:
      return 'error';
  }
}

const EMPTY_APPLICATION_METADATA: Readonly<Record<string, string>> = Object.freeze({});

function applicationMetadataRecord(
  metadata: ReadonlyMap<string, string>
): Readonly<Record<string, string>> {
  if (metadata.size === 0) return EMPTY_APPLICATION_METADATA;
  const record: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const [key, value] of metadata) record[key] = value;
  return validateApplicationMetadata(record);
}

const INVALID_UNICODE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/u;

function validateApplicationMetadata(
  metadata: Record<string, unknown>
): Readonly<Record<string, string>> {
  for (const key of Object.keys(metadata)) {
    const value = requireString(metadata[key], `metadata.${key}`);
    if (
      key.length === 0 ||
      key.includes('\0') ||
      value.includes('\0') ||
      INVALID_UNICODE.test(key) ||
      INVALID_UNICODE.test(value)
    ) {
      throw new ZLinkConfigurationException(
        'Channel application metadata keys must be non-empty and keys and values must be valid Unicode without NUL.'
      );
    }
  }
  return Object.freeze(metadata as Record<string, string>);
}

function optionalFlowId(value: unknown): string | undefined {
  return value === undefined || value === null ? undefined : requireFlowId(value);
}

function optionalFlowOrigin(value: unknown): ZLinkFlowOrigin | undefined {
  return value === undefined || value === null ? undefined : requireFlowOrigin(value);
}

function requireFlowId(value: unknown): string {
  const flowId = requireDecodedString(value, 'flowId');
  if (!CHANNEL_FLOW_TEXT.test(flowId)) {
    throw new ZLinkConfigurationException('Channel envelope flowId must be a lowercase UUIDv7.');
  }
  return flowId;
}

function requireFlowOrigin(value: unknown): ZLinkFlowOrigin {
  switch (value) {
    case 1:
      return 'Inbound';
    case 2:
      return 'Timer';
    case 3:
      return 'Application';
    case 4:
      return 'Lifecycle';
  }
  throw new ZLinkConfigurationException('Channel envelope flowOrigin is invalid.');
}

function requireChannelMessageKind(value: unknown): ZLinkChannelMessageKind {
  if (
    value === ZLinkChannelMessageKind.Request ||
    value === ZLinkChannelMessageKind.Response ||
    value === ZLinkChannelMessageKind.Command ||
    value === ZLinkChannelMessageKind.Publish ||
    value === ZLinkChannelMessageKind.Error
  ) {
    return value;
  }
  throw new ZLinkConfigurationException('Channel envelope kind is not supported.');
}

function requireString(value: unknown, fieldName: string): string {
  if (typeof value !== 'string') {
    throw new ZLinkConfigurationException(`Channel envelope ${fieldName} must be a string.`);
  }
  if (value.includes('\0') || INVALID_UNICODE.test(value)) {
    throw new ZLinkConfigurationException(
      `Channel envelope ${fieldName} must be valid Unicode without NUL.`
    );
  }
  return value;
}

function requireDecodedString(value: unknown, fieldName: string): string {
  if (typeof value !== 'string') {
    throw new ZLinkConfigurationException(`Channel envelope ${fieldName} must be a string.`);
  }
  if (value.includes('\0')) {
    throw new ZLinkConfigurationException(`Channel envelope ${fieldName} must not contain NUL.`);
  }
  return value;
}

function requireDecodedNullableString(value: unknown, fieldName: string): string | null {
  if (value === null) return null;
  return requireDecodedString(value, fieldName);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isAsciiString(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) >= 0x80) return false;
  }
  return true;
}

function writeAsciiProtoField(out: Buffer, pos: number, tag: number, value: string): number {
  const len = value.length;
  out[pos++] = tag;
  out[pos++] = len;
  for (let i = 0; i < len; i++) {
    out[pos++] = value.charCodeAt(i);
  }
  return pos;
}
