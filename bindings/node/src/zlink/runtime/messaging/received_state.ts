// SPDX-License-Identifier: MPL-2.0

import { Received } from '../../contracts/messaging/received';
import { Message } from '../../contracts/messaging/message';
import { replaceMessageParts } from '../../contracts/messaging/message_parts_envelope';
import type { ReplyOperation, SendOperation } from '../../contracts/messaging/operations';
import type { ReplyToken } from '../../contracts/messaging/received';
import { RoutingId } from '../../contracts/core/routing_id';
import { freezeMessageParts } from './message_parts_state';

export interface ReplyContext {
  beginReply(): ReplyOperation;
}

export interface SendContext {
  beginSend(): SendOperation;
}

interface ReceivedState {
  routingId: RoutingId | null;
  replyToken: ReplyToken | null;
  routeGeneration: bigint;
  _replyContext: ReplyContext | null;
  _sendContext: SendContext | null;
}

export function createReceived(
  parts: readonly Message[],
  routingId: RoutingId | null = null,
  replyToken: ReplyToken | null = null,
  replyContext: ReplyContext | null = null,
  sendContext: SendContext | null = null
): Received {
  const received = new Received();
  replaceReceived(
    received,
    freezeMessageParts(parts),
    routingId,
    replyToken,
    replyContext,
    sendContext
  );
  return received;
}

export function replaceReceived(
  target: Received,
  parts: Message[],
  routingId: RoutingId | null = null,
  replyToken: ReplyToken | null = null,
  replyContext: ReplyContext | null = null,
  sendContext: SendContext | null = null,
  routeGeneration = 0n
): void {
  const state = target as unknown as ReceivedState;
  replaceMessageParts(target, parts);
  state.routingId = routingId;
  state.replyToken = replyToken;
  state.routeGeneration = routeGeneration;
  state._replyContext = replyContext;
  state._sendContext = sendContext;
}
