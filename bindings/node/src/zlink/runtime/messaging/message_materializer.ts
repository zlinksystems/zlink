// SPDX-License-Identifier: MPL-2.0

import {
  Message,
  Received,
  ReplyToken,
  RoutingId,
  TopicMessage,
  type MessageLike
} from '../../contracts';
import { hasReadReceivePart } from '../../contracts/messaging/message';
import { normalizeRoutingId, routingIdFromOwnedBuffer } from '../core/routing_id';
import {
  createReplyToken,
} from '../../contracts/messaging/received';
import {
  messageFromOwnedBuffer,
  messageFromNativeFrame,
  messageFromSnapshot,
  type MessageSnapshot
} from './message_snapshot';
import {
  createReceived,
  replaceReceived
} from './received_state';
import {
  createReceivedReplyOperation,
  createReceivedSendOperation,
  type ReceivedSendOperations,
} from './received_operations';
import {
  createTopicMessage,
  replaceTopicMessage,
  replaceTopicMessageNativeSinglePart
} from './topic_message_state';

export interface NativeReceivedEnvelope {
  parts?: MessageSnapshot[];
  nativeFrames?: unknown[];
  data?: Buffer;
  nativeMessage?: unknown;
  routingId?: Buffer | null;
  replyToken?: bigint | null;
  routeGeneration?: bigint;
}

type NativeReceivedBufferParts = readonly Buffer[];

/** Internal receive transfer: either an envelope or an unrouted native frame. */
export type NativeReceivedRaw = NativeReceivedEnvelope | NativeReceivedBufferParts | object;

export interface NativeTopicMessageRaw {
  topic: string;
  nativeMessage?: unknown;
  nativeFrames?: unknown[];
  routingId?: Buffer | null;
}

function isNativeReceivedBufferParts(
  raw: NativeReceivedRaw
): raw is NativeReceivedBufferParts {
  return Array.isArray(raw);
}

export interface RoutedReceiveOperations extends ReceivedSendOperations<Buffer> {
  readonly replyOwner: object;
  reply(routingId: Buffer, token: ReplyToken, parts: readonly MessageLike[]): void;
}

interface RoutedReceiveContext {
  routingId: Buffer | null;
  replyToken: ReplyToken | null;
  operations: RoutedReceiveOperations;
  sendContext: { beginSend(): ReturnType<typeof createReceivedSendOperation> };
  replyContext: { beginReply(): ReturnType<typeof createReceivedReplyOperation> };
}

const routedReceiveContexts = new WeakMap<Received, RoutedReceiveContext>();

export function routedReceivedPrefersManagedBuffer(target: Received): boolean {
  const parts = target.parts;
  // A size check fully reads an empty part. A nonempty part that was only
  // sized stays eligible for native forwarding, just like an unread part.
  return parts.length > 0 && parts.every(hasReadReceivePart);
}

export function routedReceivedRoutingBytes(target: Received): Buffer | null {
  return target.routingId === null ? null : normalizeRoutingId(target.routingId);
}

function envelopeOf(raw: NativeReceivedRaw): NativeReceivedEnvelope | null {
  const candidate = raw as NativeReceivedEnvelope;
  return candidate.data !== undefined
      || candidate.nativeMessage !== undefined
      || candidate.nativeFrames !== undefined
      || candidate.parts !== undefined
      || candidate.routingId !== undefined
      || candidate.replyToken !== undefined
    ? candidate
    : null;
}

function wrapNativeRoutingId(routingId: Buffer | null | undefined): RoutingId | null {
  if (!routingId || routingId.length === 0) {
    return null;
  }
  return routingIdFromOwnedBuffer(routingId);
}

function materializeParts(parts: MessageSnapshot[]): Message[] {
  if (parts.length === 1) {
    return [messageFromSnapshot(parts[0])];
  }
  const messages = new Array<Message>(parts.length);
  for (let i = 0; i < parts.length; i += 1) {
    messages[i] = messageFromSnapshot(parts[i]);
  }
  return messages;
}

function materializeReceivedParts(raw: NativeReceivedRaw): Message[] {
  if (isNativeReceivedBufferParts(raw)) {
    const messages = new Array<Message>(raw.length);
    for (let i = 0; i < raw.length; i += 1) {
      messages[i] = messageFromOwnedBuffer(raw[i]);
    }
    return messages;
  }
  const envelope = envelopeOf(raw);
  if (envelope === null) {
    if (Buffer.isBuffer(raw)) {
      return [messageFromOwnedBuffer(raw)];
    }
    return [messageFromNativeFrame(raw)];
  }
  if (envelope.data !== undefined) {
    return [messageFromOwnedBuffer(envelope.data, envelope.nativeMessage)];
  }
  if (envelope.nativeMessage !== undefined) {
    return [messageFromNativeFrame(envelope.nativeMessage, true)];
  }
  if (envelope.nativeFrames !== undefined) {
    const frames = envelope.nativeFrames;
    const messages = new Array<Message>(frames.length);
    for (let i = 0; i < frames.length; i += 1) {
      messages[i] = messageFromNativeFrame(frames[i], true);
    }
    return messages;
  }
  return materializeParts(envelope.parts ?? []);
}

export function materializeReceived(
  raw: NativeReceivedRaw,
  sendOperations?: ReceivedSendOperations<Buffer | null>
): Received {
  const routingId = envelopeOf(raw)?.routingId ?? null;
  return createReceived(
    materializeReceivedParts(raw),
    wrapNativeRoutingId(routingId),
    null,
    null,
    sendOperations ? { beginSend: () => createReceivedSendOperation(routingId, sendOperations) }
      : null
  );
}

export function materializeReceivedInto(
  target: Received,
  raw: NativeReceivedRaw,
  sendOperations?: ReceivedSendOperations<Buffer | null>
): void {
  const routingId = envelopeOf(raw)?.routingId ?? null;
  replaceReceived(
      target,
      materializeReceivedParts(raw),
      wrapNativeRoutingId(routingId),
      null,
      null,
      sendOperations ? { beginSend: () => createReceivedSendOperation(routingId, sendOperations) }
        : null
    );
}

export function materializeRoutedReceivedInto(
  target: Received,
  raw: NativeReceivedRaw,
  operations: RoutedReceiveOperations
): void {
  const envelope = envelopeOf(raw);
  if (envelope === null) {
    throw new Error('routed receive requires a receive envelope');
  }
  let context = routedReceiveContexts.get(target);
  if (!context) {
    context = {
      routingId: null,
      replyToken: null,
      operations,
      sendContext: {
        beginSend() {
          const routingId = context!.routingId;
          const operations = context!.operations;
          if (routingId == null) throw new Error('missing routed send target');
          return createReceivedSendOperation(routingId, operations);
        }
      },
      replyContext: {
        beginReply() {
          const routingId = context!.routingId;
          const replyToken = context!.replyToken;
          const operations = context!.operations;
          if (routingId == null || replyToken == null) {
            throw new Error('missing request reply target');
          }
          return createReceivedReplyOperation((parts) =>
            operations.reply(routingId, replyToken, parts));
        }
      }
    };
    routedReceiveContexts.set(target, context);
  }
  context.routingId = envelope.routingId ?? null;
  context.operations = operations;
  const rawReplyToken = envelope.replyToken ?? 0n;
  context.replyToken = rawReplyToken === 0n
    ? null
    : createReplyToken(operations.replyOwner, rawReplyToken);
  const previousRoutingBytes = routedReceivedRoutingBytes(target);
  const routingId = context.routingId === null
    ? null
    : previousRoutingBytes !== null
      && (previousRoutingBytes === context.routingId || previousRoutingBytes.equals(context.routingId))
      ? target.routingId
      : wrapNativeRoutingId(context.routingId);
  replaceReceived(
      target,
      materializeReceivedParts(raw),
      routingId,
      context.replyToken,
      context.replyToken ? context.replyContext : null,
      context.routingId == null ? null : context.sendContext,
      envelope.routeGeneration ?? 0n
    );
}

export function materializeTopicMessage(raw: NativeTopicMessageRaw): TopicMessage {
  return createTopicMessage(
    raw.topic,
    materializeReceivedParts(raw),
    wrapNativeRoutingId(raw.routingId)
  );
}

export function adoptTopicMessage(result: TopicMessage, raw: NativeTopicMessageRaw): void {
  const routingId = wrapNativeRoutingId(raw.routingId);
  if (raw.nativeMessage !== undefined) {
    replaceTopicMessageNativeSinglePart(result, raw.topic, raw.nativeMessage, routingId);
  } else {
    replaceTopicMessage(result, raw.topic, materializeReceivedParts(raw), routingId);
  }
}
