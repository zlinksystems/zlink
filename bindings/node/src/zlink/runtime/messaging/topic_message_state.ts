// SPDX-License-Identifier: MPL-2.0

import { TopicMessage } from '../../contracts/messaging/topic_message';
import {
  Message,
  acquireMessageWrapper,
  closeMessageWrapper,
  ownMessageWrapper,
  refillNativeMessageWrapper
} from '../../contracts/messaging/message';
import { replaceMessageParts } from '../../contracts/messaging/message_parts_envelope';
import { RoutingId } from '../../contracts/core/routing_id';
import {
  freezeMessageParts,
  freezeOwnedMessageParts
} from './message_parts_state';

interface TopicMessageState {
  parts: Message[];
  routingId: RoutingId | null;
  topic: string;
  _reusableSinglePart: Message | null;
  _reusableSinglePartSlots: Message[][];
}

export function createTopicMessage(
  topic: string,
  parts: readonly Message[],
  routingId: RoutingId | null = null
): TopicMessage {
  const message = new TopicMessage();
  replaceTopicMessage(message, topic, freezeMessageParts(parts), routingId);
  return message;
}

export function replaceTopicMessage(
  target: TopicMessage,
  topic: string,
  parts: Message[],
  routingId: RoutingId | null = null
): void {
  const state = target as unknown as TopicMessageState;
  const candidate = state._reusableSinglePart;
  state._reusableSinglePart = null;
  state._reusableSinglePartSlots = [];
  replaceMessageParts(target, parts);
  if (candidate !== null) {
    closeMessageWrapper(candidate, target);
  }
  state.routingId = routingId;
  state.topic = topic;
}

/**
 * Replace a caller-provided result with a single received frame.
 * The previously visible single part becomes the next receive candidate only
 * after the new payload has been adopted, so no public part is reused early.
 */
export function replaceTopicMessageNativeSinglePart(
  target: TopicMessage,
  topic: string,
  nativeMessage: unknown,
  routingId: RoutingId | null = null
): void {
  const state = target as unknown as TopicMessageState;
  const candidate = state._reusableSinglePart;
  const next = ownMessageWrapper(candidate === null
    ? acquireMessageWrapper(undefined, 1, nativeMessage, undefined, true)
    : refillNativeMessageWrapper(candidate, nativeMessage), target);
  const previous = state.parts;
  state.parts = frozenSinglePartSlot(state, next);
  state._reusableSinglePart = previous.length === 1 ? previous[0] : null;

  if (candidate !== null && next !== candidate) {
    state._reusableSinglePartSlots =
      state._reusableSinglePartSlots.filter(slot => slot[0] !== candidate);
    closeMessageWrapper(candidate, target);
  }
  if (previous.length !== 1) {
    for (const part of previous) {
      closeMessageWrapper(part, target);
    }
  }
  state.routingId = routingId;
  state.topic = topic;
}

function frozenSinglePartSlot(state: TopicMessageState, part: Message): Message[] {
  for (const slot of state._reusableSinglePartSlots) {
    if (slot[0] === part) {
      return slot;
    }
  }
  const slot = freezeOwnedMessageParts([part]);
  if (state._reusableSinglePartSlots.length < 2) {
    state._reusableSinglePartSlots.push(slot);
  }
  return slot;
}
