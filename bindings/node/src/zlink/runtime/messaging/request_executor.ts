// SPDX-License-Identifier: MPL-2.0

import type { Message } from '../../contracts';
import { messageFromNativeBuffer } from '../buffers/message_conversion';

export function messagesFromNativeBuffers(
  buffers: readonly Buffer[] | null | undefined
): Message[] {
  return buffers?.map(messageFromNativeBuffer) ?? [];
}
